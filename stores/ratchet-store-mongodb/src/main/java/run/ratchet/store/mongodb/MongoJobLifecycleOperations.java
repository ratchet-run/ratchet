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
import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Filters.ne;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.inc;
import static com.mongodb.client.model.Updates.set;
import static com.mongodb.client.model.Updates.unset;
import static run.ratchet.store.entity.JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE;
import static run.ratchet.store.mongodb.MongoFieldNames.ATTEMPTS;
import static run.ratchet.store.mongodb.MongoFieldNames.CANCELED_CLAIM_SEQ;
import static run.ratchet.store.mongodb.MongoFieldNames.CANCEL_ACCEPTED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.CHILD_RUN_TIME_MS;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_SEQ;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_TOKEN;
import static run.ratchet.store.mongodb.MongoFieldNames.COMPLETION_TOKEN;
import static run.ratchet.store.mongodb.MongoFieldNames.CRASH_COUNT;
import static run.ratchet.store.mongodb.MongoFieldNames.DEPENDS_ON;
import static run.ratchet.store.mongodb.MongoFieldNames.ENDED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.ERROR_MESSAGE;
import static run.ratchet.store.mongodb.MongoFieldNames.EXECUTION_DURATION_MS;
import static run.ratchet.store.mongodb.MongoFieldNames.EXECUTION_END_TIME;
import static run.ratchet.store.mongodb.MongoFieldNames.EXECUTION_START_TIME;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_RESULT;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_TYPE;
import static run.ratchet.store.mongodb.MongoFieldNames.LAST_ERROR;
import static run.ratchet.store.mongodb.MongoFieldNames.PAUSED_FROM_STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.PICKED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.PICKED_BY;
import static run.ratchet.store.mongodb.MongoFieldNames.QUEUE_WAIT_MS;
import static run.ratchet.store.mongodb.MongoFieldNames.RESULT_TYPE;
import static run.ratchet.store.mongodb.MongoFieldNames.SCHEDULED_TIME;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.TAGS;
import static run.ratchet.store.mongodb.MongoFieldNames.TARGET_MISSING_SINCE;
import static run.ratchet.store.mongodb.MongoFieldNames.TERMINATED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.UPDATED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.VERSION;
import static run.ratchet.store.mongodb.MongoJobCrudOperations.ORPHAN_EXECUTION_CLOSE_BATCH;
import static run.ratchet.store.mongodb.MongoStoreContext.TRANSACTION_OPTIONS;
import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_QUEUE;

import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.TransactionBody;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.result.UpdateResult;
import java.io.Serial;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jboss.logging.Logger;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.mongodb.MongoClaimRecovery.Candidate;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobPauseStore;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.JobTerminalStore;
import run.ratchet.store.util.BulkRetryFilters;
import run.ratchet.store.util.StatusClassifier;

/**
 * Job state-transition operations. Every method targets a specific {@code (id, status)}
 * precondition to stay race-free — Mongo has no row lock, so safety comes from atomic filters plus
 * transactions when a transition also updates a cross-collection invariant. Cross-job side effects
 * (e.g. bumping batch counters on success) are delegated back into {@link MongoBatchOperations}.
 */
final class MongoJobLifecycleOperations
    implements JobBatchStatusStore, JobPauseStore, JobRetryStore, JobTerminalStore {

  private static final Logger log = Logger.getLogger(MongoJobLifecycleOperations.class);

  private final MongoStoreContext ctx;
  private final MongoBatchOperations batches;
  private final MongoBusinessKeyReservations reservations;
  private final MongoJobQueryOperations query;

  MongoJobLifecycleOperations(MongoStoreContext ctx, MongoBatchOperations batches) {
    this(ctx, batches, new MongoBusinessKeyReservations(ctx), new MongoJobQueryOperations(ctx));
  }

  MongoJobLifecycleOperations(
      MongoStoreContext ctx,
      MongoBatchOperations batches,
      MongoBusinessKeyReservations reservations) {
    this(ctx, batches, reservations, new MongoJobQueryOperations(ctx));
  }

  MongoJobLifecycleOperations(
      MongoStoreContext ctx, MongoBatchOperations batches, MongoJobQueryOperations query) {
    this(ctx, batches, new MongoBusinessKeyReservations(ctx), query);
  }

  MongoJobLifecycleOperations(
      MongoStoreContext ctx,
      MongoBatchOperations batches,
      MongoBusinessKeyReservations reservations,
      MongoJobQueryOperations query) {
    this.ctx = ctx;
    this.batches = batches;
    this.reservations = reservations;
    this.query = query;
  }

  @Override
  public void updateJobStatus(UUID id, JobStatus status, String errorMessage) {
    // A live target is a plain status set. Terminal targets route through the guarded terminal
    // methods so the picked-by/terminated-at cleanup matches the SQL stores, which never let
    // updateJobStatus flip a row straight to a terminal status without that bookkeeping.
    if (!StatusClassifier.isLiveStatus(status)) {
      switch (status) {
        case CANCELED -> cancelJob(id);
        case FAILED -> markJobFailedTerminal(id, errorMessage, 0, null);
        case SUCCEEDED -> markJobSucceededMinimal(id, null, null, null, null);
        default -> throw new IllegalArgumentException("Unsupported status target: " + status);
      }
      return;
    }
    runMutation(
        "update_status",
        () -> {
          Instant now = Instant.now();
          Bson updates =
              combine(
                  set(STATUS, status.name()),
                  unset(CANCELED_CLAIM_SEQ),
                  set(UPDATED_AT, DocumentMapper.toDate(now)),
                  set(TERMINATED_AT, terminalDate(status, now)),
                  inc(VERSION, 1));
          Bson statusUpdate =
              errorMessage == null ? updates : combine(updates, set(LAST_ERROR, errorMessage));
          transactionalStatusMutation(
              id, status, session -> ctx.jobs().updateOne(session, eq(ID, id), statusUpdate));
        });
  }

  @Override
  public boolean compareAndSwapStatus(
      UUID id, JobStatus expected, JobStatus newStatus, String error) {
    if (!StatusClassifier.isLiveStatus(expected)) {
      throw new IllegalArgumentException(
          "compareAndSwapStatus expected must be a live status; got " + expected);
    }
    return ctx.timedStoreOperation(
        "compare_and_swap_status",
        () -> {
          Instant now = Instant.now();
          return transactionalStatusMutation(
              id,
              newStatus,
              session -> {
                Document current =
                    newStatus == JobStatus.CANCELED && expected == JobStatus.RUNNING
                        ? ctx.jobs()
                            .find(session, and(eq(ID, id), eq(STATUS, expected.name())))
                            .first()
                        : null;
                Long cancelClaim =
                    current != null && current.get(CLAIM_SEQ) instanceof Number claim
                        ? claim.longValue()
                        : null;
                if ((newStatus == JobStatus.FAILED || newStatus == JobStatus.CANCELED)
                    && expected == JobStatus.RUNNING) {
                  return ctx.jobs()
                      .updateOne(
                          session,
                          and(eq(ID, id), eq(STATUS, expected.name())),
                          combine(
                              set(STATUS, newStatus.name()),
                              set(CANCELED_CLAIM_SEQ, cancelClaim),
                              set(LAST_ERROR, error),
                              set(EXECUTION_START_TIME, DocumentMapper.toDate(now)),
                              set(EXECUTION_END_TIME, DocumentMapper.toDate(now)),
                              set(EXECUTION_DURATION_MS, 0L),
                              set(PICKED_BY, null),
                              set(PICKED_AT, null),
                              set(UPDATED_AT, DocumentMapper.toDate(now)),
                              set(TERMINATED_AT, terminalDate(newStatus, now)),
                              inc(VERSION, 1)));
                }
                Bson updates =
                    combine(
                        set(STATUS, newStatus.name()),
                        set(CANCELED_CLAIM_SEQ, cancelClaim),
                        set(UPDATED_AT, DocumentMapper.toDate(now)),
                        set(TERMINATED_AT, terminalDate(newStatus, now)),
                        inc(VERSION, 1));
                if (error != null || !StatusClassifier.isLiveStatus(newStatus)) {
                  updates = combine(updates, set(LAST_ERROR, error));
                }
                return ctx.jobs()
                    .updateOne(session, and(eq(ID, id), eq(STATUS, expected.name())), updates);
              });
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public int incrementRetryAttempt(
      UUID id, @Nullable Long expectedClaimSeq, @Nullable Integer expectedAttempts) {
    return intMutation(
        "increment_retry_attempt",
        () -> {
          Bson filter = and(eq(ID, id), in(STATUS, List.of("RUNNING", "WAITING")));
          if (expectedAttempts != null) filter = and(filter, eq(ATTEMPTS, expectedAttempts));
          Document doc =
              ctx.jobs()
                  .findOneAndUpdate(
                      fenced(filter, expectedClaimSeq),
                      combine(
                          inc(ATTEMPTS, 1),
                          set(UPDATED_AT, DocumentMapper.toDate(Instant.now())),
                          inc(VERSION, 1)),
                      new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
          if (doc == null) {
            log.debugf(
                "Retry attempt was not incremented because job %s is missing or not retryable", id);
            return -1;
          }
          return doc.getInteger(ATTEMPTS);
        });
  }

  @Override
  public boolean tryPickUpJob(UUID id, String nodeId) {
    ctx.claimRecovery.retryFailedClaims();
    return ctx.claimRecovery.execute(
        nodeId,
        "pickup_job",
        attempt -> {
          Bson pending = eq(STATUS, "PENDING");
          while (true) {
            Document doc =
                ctx.jobs()
                    .find(and(eq(ID, id), pending))
                    .projection(new Document(VERSION, 1))
                    .first();
            if (doc == null) return false;
            Candidate candidate = new Candidate(doc);
            Date pickedAt = DocumentMapper.toDate(Instant.now());
            var jobs = ctx.jobs().withWriteConcern(ctx.claimWriteConcern());
            attempt.beforeWrite(List.of(candidate));
            UpdateResult result =
                jobs.updateOne(
                    candidate.filter(pending),
                    combine(
                        set(STATUS, "RUNNING"),
                        set(PICKED_BY, nodeId),
                        set(PICKED_AT, pickedAt),
                        set(UPDATED_AT, pickedAt),
                        set(CLAIM_TOKEN, attempt.token),
                        inc(CLAIM_SEQ, 1L),
                        inc(VERSION, 1)));
            if (result.getModifiedCount() > 0) return true;
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public JobCompletionResult commitCompletion(JobCompletionPlan plan) {
    return ctx.reportingTransientFailures(
        "commit completion", () -> MongoCompletionOperations.commit(ctx, reservations, plan));
  }

  @Override
  public boolean markJobSucceeded(
      UUID id,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs) {
    return ctx.timedStoreOperation(
        "mark_succeeded",
        () -> {
          Instant now = Instant.now();
          return transactionalStatusMutation(
              id,
              JobStatus.SUCCEEDED,
              session ->
                  ctx.jobs()
                      .updateOne(
                          session,
                          and(eq(ID, id), eq(STATUS, "RUNNING")),
                          combine(
                              set(STATUS, "SUCCEEDED"),
                              set(JOB_RESULT, resultJson),
                              set(RESULT_TYPE, resultType),
                              set(EXECUTION_START_TIME, DocumentMapper.toDate(start)),
                              set(EXECUTION_END_TIME, DocumentMapper.toDate(end)),
                              set(TERMINATED_AT, DocumentMapper.toDate(now)),
                              set(EXECUTION_DURATION_MS, durationMs),
                              set(QUEUE_WAIT_MS, queueWaitMs),
                              set(LAST_ERROR, null),
                              set(UPDATED_AT, DocumentMapper.toDate(now)),
                              inc(VERSION, 1))));
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public boolean markJobSucceededMinimal(
      UUID id, Instant start, Instant end, Long durationMs, Long queueWaitMs) {
    return ctx.timedStoreOperation(
        "mark_succeeded_minimal",
        () -> {
          Instant now = Instant.now();
          return transactionalStatusMutation(
              id,
              JobStatus.SUCCEEDED,
              session ->
                  ctx.jobs()
                      .updateOne(
                          session,
                          and(eq(ID, id), eq(STATUS, "RUNNING")),
                          combine(
                              set(STATUS, "SUCCEEDED"),
                              set(EXECUTION_START_TIME, DocumentMapper.toDate(start)),
                              set(EXECUTION_END_TIME, DocumentMapper.toDate(end)),
                              set(TERMINATED_AT, DocumentMapper.toDate(now)),
                              set(EXECUTION_DURATION_MS, durationMs),
                              set(QUEUE_WAIT_MS, queueWaitMs),
                              set(LAST_ERROR, null),
                              set(UPDATED_AT, DocumentMapper.toDate(now)),
                              inc(VERSION, 1))));
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public boolean markJobSucceededAndUpdateBatch(
      UUID jobId,
      String resultJson,
      String resultType,
      Instant start,
      Instant end,
      Long durationMs,
      Long queueWaitMs,
      UUID batchId) {
    return ctx.timedStoreOperation(
        "mark_succeeded_and_update_batch",
        () -> {
          try (ClientSession session = ctx.startSession()) {
            return session.withTransaction(
                () -> {
                  Instant now = Instant.now();
                  UpdateResult result =
                      ctx.jobs()
                          .updateOne(
                              session,
                              and(eq(ID, jobId), eq(STATUS, "RUNNING")),
                              combine(
                                  set(STATUS, "SUCCEEDED"),
                                  set(JOB_RESULT, resultJson),
                                  set(RESULT_TYPE, resultType),
                                  set(EXECUTION_START_TIME, DocumentMapper.toDate(start)),
                                  set(EXECUTION_END_TIME, DocumentMapper.toDate(end)),
                                  set(TERMINATED_AT, DocumentMapper.toDate(now)),
                                  set(EXECUTION_DURATION_MS, durationMs),
                                  set(QUEUE_WAIT_MS, queueWaitMs),
                                  set(LAST_ERROR, null),
                                  set(UPDATED_AT, DocumentMapper.toDate(now)),
                                  inc(VERSION, 1)));
                  if (result.getModifiedCount() == 0) {
                    return false;
                  }
                  reservations.releaseByOwner(session, jobId, OWNER_TABLE_QUEUE);
                  batches.incrementCompletedAtomic(
                      session, batchId, JobCompletionPlan.batchContributionMs(durationMs));
                  return true;
                },
                TRANSACTION_OPTIONS);
          }
        },
        updated -> updated ? "updated" : "miss");
  }

  @Override
  public ClaimRetryResult retryClaim(ClaimRetry retry) {
    return ctx.timedStoreOperation(
        "schedule_retry",
        () -> {
          try (ClientSession session = ctx.startSession()) {
            return session.withTransaction(() -> retryClaim(session, retry), TRANSACTION_OPTIONS);
          }
        },
        result -> result == ClaimRetryResult.SCHEDULED ? "updated" : "miss");
  }

  private ClaimRetryResult retryClaim(ClientSession session, ClaimRetry retry) {
    Bson fence =
        and(
            eq(ID, retry.jobId()),
            eq(STATUS, "RUNNING"),
            eq(CLAIM_SEQ, retry.claimSeq()),
            MongoStoreContext.matchesCounter(ATTEMPTS, retry.expectedAttempts()));
    Document child =
        ctx.jobs()
            .find(session, fence)
            .projection(new Document(JOB_TYPE, 1).append(DEPENDS_ON, 1))
            .first();
    if (child == null) {
      if (retry.claimSeq() > 0
          && ctx.jobs()
                  .find(
                      session,
                      and(
                          eq(ID, retry.jobId()),
                          eq(STATUS, "CANCELED"),
                          eq(CANCELED_CLAIM_SEQ, retry.claimSeq())))
                  .projection(new Document(ID, 1))
                  .first()
              != null) {
        return ClaimRetryResult.CANCELED_UNDER_CLAIM;
      }
      return ClaimRetryResult.SUPERSEDED;
    }
    boolean paused = false;
    UUID parentId = child.get(DEPENDS_ON, UUID.class);
    if ("BATCH_CHILD".equals(child.getString(JOB_TYPE)) && parentId != null) {
      Document parent =
          ctx.jobs()
              .findOneAndUpdate(
                  session,
                  and(eq(ID, parentId), in(STATUS, "PENDING", "PAUSED")),
                  inc(VERSION, 1),
                  new FindOneAndUpdateOptions()
                      .projection(new Document(STATUS, 1))
                      .returnDocument(ReturnDocument.AFTER));
      if (parent == null) {
        Document closed =
            ctx.jobs().find(session, eq(ID, parentId)).projection(new Document(STATUS, 1)).first();
        return ClaimRetryResult.parentClosed(
            parentId, closed == null ? null : JobStatus.valueOf(closed.getString(STATUS)));
      }
      paused = "PAUSED".equals(parent.getString(STATUS));
    }
    if (!rescheduleInSession(
        session,
        fence,
        paused,
        retry.error(),
        retry.scheduledTime(),
        retry.attemptsToStore(),
        retry.alreadyCharged() ? 1 : 2,
        null)) {
      // Nothing may commit the parent version fence without releasing the matching child.
      throw new RatchetTransientStoreException("Claim changed while rescheduling " + retry.jobId());
    }
    var failedExecution = retry.failedExecution();
    if (failedExecution != null) {
      if (failedExecution.existingClaimOnly()) {
        MongoExecutionAuditOperations.finishFailed(ctx, session, failedExecution, retry.claimSeq());
      } else {
        MongoExecutionAuditOperations.save(ctx, session, failedExecution.toEntity());
      }
    }
    return ClaimRetryResult.SCHEDULED;
  }

  @Override
  public boolean scheduleJobRetry(
      UUID id,
      String error,
      Instant newScheduledTime,
      int attempts,
      @Nullable Long expectedClaimSeq) {
    Bson filter =
        fenced(and(eq(ID, id), in(STATUS, List.of("RUNNING", "WAITING"))), expectedClaimSeq);
    return reschedule("schedule_retry", filter, error, newScheduledTime, attempts);
  }

  @Override
  public boolean retryWaitingAfterSignalTimeout(
      UUID id, String error, Instant scheduledTime, int expectedAttempts, int expectedVersion) {
    Bson filter =
        and(
            eq(ID, id),
            eq(STATUS, "WAITING"),
            MongoStoreContext.matchesCounter(ATTEMPTS, expectedAttempts),
            MongoStoreContext.matchesCounter(VERSION, expectedVersion));
    return reschedule(
        "retry_waiting_after_signal_timeout", filter, error, scheduledTime, expectedAttempts + 1);
  }

  @Override
  public boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq) {
    return releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq, null, null);
  }

  @Override
  public boolean releaseClaimForMissingTarget(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      Instant missingSince) {
    return releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq, missingSince, null);
  }

  @Override
  public boolean markMissingTarget(UUID id, Instant missingSince) {
    return booleanMutation(
        "mark_missing_target",
        () -> {
          Document since =
              new Document(
                  "$ifNull",
                  List.of("$" + TARGET_MISSING_SINCE, DocumentMapper.toDate(missingSince)));
          return ctx.jobs()
                  .updateOne(
                      and(eq(ID, id), in(STATUS, "PENDING", "RUNNING", "WAITING", "PAUSED")),
                      List.of(new Document("$set", new Document(TARGET_MISSING_SINCE, since))))
                  .getMatchedCount()
              > 0;
        });
  }

  @Override
  public boolean clearMissingTarget(UUID id, long claimSeq) {
    return booleanMutation(
        "clear_missing_target",
        () ->
            ctx.jobs()
                    .updateOne(
                        and(eq(ID, id), eq(STATUS, "RUNNING"), eq(CLAIM_SEQ, claimSeq)),
                        unset(TARGET_MISSING_SINCE))
                    .getMatchedCount()
                > 0);
  }

  boolean releaseClaim(
      UUID id,
      @Nullable String reason,
      Instant scheduledTime,
      int expectedAttempts,
      long claimSeq,
      @Nullable Instant missingSince,
      @Nullable Predicate<ClientSession> afterRelease) {
    Bson filter =
        and(
            eq(ID, id),
            eq(STATUS, "RUNNING"),
            eq(ATTEMPTS, expectedAttempts),
            eq(CLAIM_SEQ, claimSeq));
    return reschedule(
        "release_claim", filter, reason, scheduledTime, null, afterRelease, missingSince);
  }

  private boolean reschedule(
      String operation,
      Bson filter,
      String error,
      Instant newScheduledTime,
      @Nullable Integer attempts) {
    return reschedule(operation, filter, error, newScheduledTime, attempts, null, null);
  }

  private boolean reschedule(
      String operation,
      Bson filter,
      @Nullable String error,
      Instant newScheduledTime,
      @Nullable Integer attempts,
      @Nullable Predicate<ClientSession> afterRelease,
      @Nullable Instant missingSince) {
    return booleanMutation(
        operation,
        () -> {
          try (ClientSession session = ctx.startSession()) {
            return session.withTransaction(
                () -> {
                  Document job =
                      ctx.jobs()
                          .find(session, filter)
                          .projection(
                              new Document(JOB_TYPE, 1)
                                  .append(DEPENDS_ON, 1)
                                  .append(TARGET_MISSING_SINCE, 1))
                          .first();
                  if (job == null) {
                    return false;
                  }
                  boolean paused = false;
                  UUID batchId = job.get(DEPENDS_ON, UUID.class);
                  if ("BATCH_CHILD".equals(job.getString(JOB_TYPE)) && batchId != null) {
                    // A write fence on the parent makes concurrent pause/resume retry this
                    // transaction instead of releasing a child against a stale parent snapshot.
                    Document parent =
                        ctx.jobs()
                            .findOneAndUpdate(
                                session,
                                eq(ID, batchId),
                                inc(VERSION, 1),
                                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
                    paused = parent != null && "PAUSED".equals(parent.getString(STATUS));
                  }
                  boolean released =
                      rescheduleInSession(
                          session,
                          filter,
                          paused,
                          error,
                          newScheduledTime,
                          attempts,
                          1,
                          // A value that is no date cannot end the wait, so replace it.
                          job.get(TARGET_MISSING_SINCE) instanceof Date ? null : missingSince);
                  if (released && afterRelease != null && !afterRelease.test(session)) {
                    // Abort the job and any parent mutation before reporting a missed release.
                    throw new ReleaseRejected();
                  }
                  return released;
                },
                TRANSACTION_OPTIONS);
          } catch (ReleaseRejected expected) {
            return false;
          }
        });
  }

  private static final class ReleaseRejected extends RuntimeException {
    @Serial private static final long serialVersionUID = 1L;

    private ReleaseRejected() {
      super(null, null, false, false);
    }
  }

  private boolean rescheduleInSession(
      ClientSession session,
      Bson filter,
      boolean paused,
      @Nullable String error,
      Instant newScheduledTime,
      @Nullable Integer attempts,
      int versionIncrement,
      @Nullable Instant missingSince) {
    List<Bson> updates = new ArrayList<>();
    if (missingSince != null) {
      updates.add(set(TARGET_MISSING_SINCE, DocumentMapper.toDate(missingSince)));
    }
    updates.add(set(STATUS, paused ? "PAUSED" : "PENDING"));
    updates.add(set(PAUSED_FROM_STATUS, paused ? "PENDING" : null));
    updates.add(set(SCHEDULED_TIME, DocumentMapper.toDate(newScheduledTime)));
    if (attempts != null) {
      updates.add(set(ATTEMPTS, attempts));
    }
    updates.add(set(LAST_ERROR, error));
    updates.add(set(PICKED_BY, null));
    updates.add(set(PICKED_AT, null));
    updates.add(unset(TERMINATED_AT));
    updates.add(set(UPDATED_AT, DocumentMapper.toDate(Instant.now())));
    updates.add(inc(VERSION, versionIncrement));
    UpdateResult result = ctx.jobs().updateOne(session, filter, combine(updates));
    return result.getModifiedCount() > 0;
  }

  @Override
  public boolean markJobFailedTerminal(
      UUID id, String terminalError, int totalAttempts, @Nullable Long expectedClaimSeq) {
    return booleanMutation(
        "mark_failed_terminal",
        () -> {
          Instant now = Instant.now();
          return transactionalStatusMutation(
              id,
              JobStatus.FAILED,
              session ->
                  ctx.jobs()
                      .updateOne(
                          session,
                          fenced(and(eq(ID, id), eq(STATUS, "RUNNING")), expectedClaimSeq),
                          combine(
                              set(STATUS, "FAILED"),
                              set(LAST_ERROR, terminalError),
                              set(ATTEMPTS, totalAttempts),
                              set(EXECUTION_START_TIME, DocumentMapper.toDate(now)),
                              set(EXECUTION_END_TIME, DocumentMapper.toDate(now)),
                              set(EXECUTION_DURATION_MS, 0L),
                              set(PICKED_BY, null),
                              set(PICKED_AT, null),
                              set(UPDATED_AT, DocumentMapper.toDate(now)),
                              set(TERMINATED_AT, DocumentMapper.toDate(now)),
                              inc(VERSION, 1))));
        });
  }

  @Override
  public boolean cancelJob(UUID id) {
    return cancelJob(id, false, null);
  }

  private boolean cancelJob(UUID id, boolean runningOnly, @Nullable Instant keyHeldUntil) {
    return booleanMutation(
        "cancel_job",
        () -> {
          Instant now = Instant.now();
          return transactionalStatusMutation(
              id,
              JobStatus.CANCELED,
              keyHeldUntil,
              session -> {
                Document running =
                    ctx.jobs().find(session, and(eq(ID, id), eq(STATUS, "RUNNING"))).first();
                // eq on the stored value also matches a document with no claim_seq field.
                Object storedClaim = running == null ? null : running.get(CLAIM_SEQ);
                Long runningClaim = storedClaim instanceof Number claim ? claim.longValue() : null;
                UpdateResult runningResult =
                    ctx.jobs()
                        .updateOne(
                            session,
                            and(eq(ID, id), eq(STATUS, "RUNNING"), eq(CLAIM_SEQ, storedClaim)),
                            combine(
                                set(STATUS, "CANCELED"),
                                set(CANCELED_CLAIM_SEQ, runningClaim),
                                set(EXECUTION_START_TIME, DocumentMapper.toDate(now)),
                                set(EXECUTION_END_TIME, DocumentMapper.toDate(now)),
                                set(EXECUTION_DURATION_MS, 0L),
                                set(PICKED_BY, null),
                                set(PICKED_AT, null),
                                set(UPDATED_AT, DocumentMapper.toDate(now)),
                                set(TERMINATED_AT, DocumentMapper.toDate(now)),
                                inc(VERSION, 1)));
                if (runningResult.getModifiedCount() > 0) {
                  return runningResult;
                }
                if (runningOnly) {
                  return runningResult;
                }
                return ctx.jobs()
                    .updateOne(
                        session,
                        and(eq(ID, id), in(STATUS, List.of("PENDING", "PAUSED", "WAITING"))),
                        combine(
                            set(STATUS, "CANCELED"),
                            set(CANCELED_CLAIM_SEQ, null),
                            set(PICKED_BY, null),
                            set(PICKED_AT, null),
                            set(UPDATED_AT, DocumentMapper.toDate(now)),
                            set(TERMINATED_AT, DocumentMapper.toDate(now)),
                            inc(VERSION, 1)));
              });
        });
  }

  @Override
  public boolean resetRunningJob(UUID id, String nodeId, long expectedClaimSeq) {
    return booleanMutation(
        "reset_running_job",
        () -> {
          UpdateResult result =
              ctx.jobs()
                  .updateOne(
                      and(
                          eq(ID, id),
                          eq(STATUS, "RUNNING"),
                          eq(PICKED_BY, nodeId),
                          eq(CLAIM_SEQ, expectedClaimSeq)),
                      combine(
                          set(STATUS, "PENDING"),
                          unset(COMPLETION_TOKEN),
                          set(PICKED_BY, null),
                          set(PICKED_AT, null),
                          set(UPDATED_AT, DocumentMapper.toDate(Instant.now())),
                          inc(VERSION, 1)));
          return result.getModifiedCount() > 0;
        });
  }

  @Override
  public int resetRunningJobs(String nodeId) {
    return intMutation(
        "reset_running_jobs",
        () -> {
          try (ClientSession session = ctx.startSession()) {
            return session.withTransaction(
                () -> {
                  Bson filter = and(eq(STATUS, "RUNNING"), eq(PICKED_BY, nodeId));
                  List<UUID> ids = new ArrayList<>();
                  for (Document doc :
                      ctx.jobs().find(session, filter).projection(new Document(ID, 1))) {
                    ids.add(doc.get(ID, UUID.class));
                  }
                  Date now = DocumentMapper.toDate(Instant.now());
                  for (int start = 0; start < ids.size(); start += ORPHAN_EXECUTION_CLOSE_BATCH) {
                    List<UUID> batch =
                        ids.subList(
                            start, Math.min(start + ORPHAN_EXECUTION_CLOSE_BATCH, ids.size()));
                    ctx.executions()
                        .updateMany(
                            session,
                            and(
                                in(JOB_ID, batch),
                                eq(STATUS, "RUNNING"),
                                eq(CANCEL_ACCEPTED_AT, null)),
                            combine(
                                set(STATUS, "FAILED"),
                                set(ENDED_AT, now),
                                set(ERROR_MESSAGE, SHUTDOWN_RELEASE_ERROR_MESSAGE)));
                  }
                  UpdateResult result =
                      ctx.jobs()
                          .updateMany(
                              session,
                              filter,
                              combine(
                                  set(STATUS, "PENDING"),
                                  unset(COMPLETION_TOKEN),
                                  set(PICKED_BY, null),
                                  set(PICKED_AT, null),
                                  set(UPDATED_AT, now),
                                  inc(VERSION, 1)));
                  return (int) result.getModifiedCount();
                },
                TRANSACTION_OPTIONS);
          }
        });
  }

  @Override
  public int cancelJobsByTag(String tag) {
    return intMutation(
        "cancel_jobs_by_tag",
        () -> {
          Instant now = Instant.now();
          // Explicit 3-status filter: ACTIVE_STATUSES includes RUNNING.
          Bson filter =
              and(
                  eq(TAGS, tag),
                  ne(JOB_TYPE, "RECURRING"),
                  in(STATUS, List.of("PENDING", "PAUSED", "WAITING")));
          try (ClientSession session = ctx.startSession()) {
            return session.withTransaction(
                () -> {
                  List<UUID> ids = new ArrayList<>();
                  for (Document doc :
                      ctx.jobs().find(session, filter).projection(new Document(ID, 1))) {
                    UUID id = doc.get(ID, UUID.class);
                    if (id != null) {
                      ids.add(id);
                    }
                  }
                  UpdateResult result =
                      ctx.jobs()
                          .updateMany(
                              session,
                              filter,
                              combine(
                                  set(STATUS, "CANCELED"),
                                  set(CANCELED_CLAIM_SEQ, null),
                                  set(PICKED_BY, null),
                                  set(PICKED_AT, null),
                                  set(UPDATED_AT, DocumentMapper.toDate(now)),
                                  set(TERMINATED_AT, DocumentMapper.toDate(now)),
                                  inc(VERSION, 1)));
                  reservations.releaseByOwners(session, ids, OWNER_TABLE_QUEUE);
                  return (int) result.getModifiedCount();
                },
                TRANSACTION_OPTIONS);
          }
        });
  }

  @Override
  public boolean resetFailedToPending(UUID id) {
    return booleanMutation(
        "reset_failed_to_pending",
        () -> {
          Instant now = Instant.now();
          return transactionalStatusMutation(
              id,
              JobStatus.PENDING,
              session -> {
                Document job =
                    ctx.jobs().find(session, and(eq(ID, id), eq(STATUS, "FAILED"))).first();
                if (!retryEligible(session, job)) {
                  return UpdateResult.acknowledged(0, 0L, null);
                }
                UpdateResult result =
                    ctx.jobs()
                        .updateOne(
                            session,
                            and(eq(ID, id), eq(STATUS, "FAILED")),
                            combine(
                                set(STATUS, "PENDING"),
                                unset(COMPLETION_TOKEN),
                                set(PAUSED_FROM_STATUS, null),
                                set(ATTEMPTS, 0),
                                set(CRASH_COUNT, 0),
                                unset(TARGET_MISSING_SINCE),
                                set(LAST_ERROR, null),
                                set(SCHEDULED_TIME, DocumentMapper.toDate(now)),
                                set(PICKED_BY, null),
                                set(PICKED_AT, null),
                                set(EXECUTION_START_TIME, null),
                                set(EXECUTION_END_TIME, null),
                                set(EXECUTION_DURATION_MS, null),
                                unset(TERMINATED_AT),
                                set(UPDATED_AT, DocumentMapper.toDate(now)),
                                inc(VERSION, 1)));
                if (result.getModifiedCount() > 0
                    && "BATCH_CHILD".equals(job.getString(JOB_TYPE))) {
                  pauseRetriedChild(session, job);
                  decrementRetryFailures(
                      session, job.get("depends_on", UUID.class), Failures.of(job));
                }
                return result;
              });
        });
  }

  @Override
  public int resetFailedToPending(JobFilter filter, int limit) {
    JobFilter failed = BulkRetryFilters.normalize(filter, limit);
    if (failed == null) {
      return 0;
    }
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            List<UUID> ids = query.findRetryableFailedJobIds(session, failed, limit);
            if (ids.isEmpty()) {
              return 0;
            }
            var children =
                ctx.jobs()
                    .find(session, and(in(ID, ids), eq(JOB_TYPE, "BATCH_CHILD")))
                    .into(new ArrayList<>());
            Instant now = Instant.now();
            UpdateResult result =
                ctx.jobs()
                    .updateMany(
                        session,
                        and(in(ID, ids), eq(STATUS, "FAILED")),
                        combine(
                            set(STATUS, "PENDING"),
                            unset(COMPLETION_TOKEN),
                            set(PAUSED_FROM_STATUS, null),
                            set(ATTEMPTS, 0),
                            set(CRASH_COUNT, 0),
                            unset(TARGET_MISSING_SINCE),
                            set(LAST_ERROR, null),
                            set(SCHEDULED_TIME, DocumentMapper.toDate(now)),
                            set(PICKED_BY, null),
                            set(PICKED_AT, null),
                            set(EXECUTION_START_TIME, null),
                            set(EXECUTION_END_TIME, null),
                            set(EXECUTION_DURATION_MS, null),
                            unset(TERMINATED_AT),
                            set(UPDATED_AT, DocumentMapper.toDate(now)),
                            inc(VERSION, 1)));
            int modified = (int) result.getModifiedCount();
            if (modified != ids.size()) {
              throw new RatchetTransientStoreException(
                  "Bulk retry selection changed concurrently: selected "
                      + ids.size()
                      + " jobs but reset "
                      + modified);
            }
            // The reservation collection is the cross-type business-key authority
            // (queue vs recurring); re-reserve each resurrected key in this transaction so
            // the whole batch commits or rolls back together, reservations included.
            for (UUID id : ids) {
              reservations.syncForStoredJob(session, id, JobStatus.PENDING);
            }
            var batchCounts = new TreeMap<UUID, Failures>();
            for (Document job : children) {
              UUID batchId = job.get("depends_on", UUID.class);
              if (!retryEligible(session, job)) {
                throw new RatchetTransientStoreException(
                    "Bulk retry selection changed concurrently: batch finished or missing");
              }
              pauseRetriedChild(session, job);
              batchCounts.merge(batchId, Failures.of(job), Failures::plus);
            }
            batchCounts.forEach(
                (batchId, count) -> decrementRetryFailures(session, batchId, count));
            return modified;
          },
          TRANSACTION_OPTIONS);
    } catch (RatchetTransientStoreException e) {
      throw e;
    } catch (RuntimeException e) {
      if (ctx.constraintDetector().isDuplicateKey(e)) {
        throw new RatchetTransientStoreException(
            "Cannot bulk-resurrect jobs: a business key is already held", e);
      }
      throw ctx.translateTransientStoreException("bulk reset failed jobs to pending", e);
    }
  }

  @Override
  public boolean transitionToPaused(UUID id, JobStatus expected) {
    if (expected == JobStatus.PAUSED) {
      throw new IllegalArgumentException("transitionToPaused expects expected != PAUSED");
    }
    if (expected == JobStatus.WAITING
        || MongoStoreContext.TERMINAL_STATUSES.contains(expected.name())) {
      return false;
    }
    return booleanMutation(
        "transition_to_paused",
        () -> {
          UpdateResult result =
              ctx.jobs()
                  .updateOne(
                      and(eq(ID, id), eq(STATUS, expected.name())),
                      combine(
                          set(STATUS, "PAUSED"),
                          set(PAUSED_FROM_STATUS, expected.name()),
                          set(UPDATED_AT, DocumentMapper.toDate(Instant.now())),
                          inc(VERSION, 1)));
          return result.getModifiedCount() > 0;
        });
  }

  @Override
  public boolean transitionFromPaused(UUID id, JobStatus target) {
    if (!MongoStoreContext.ACTIVE_STATUSES.contains(target.name())
        || target == JobStatus.PAUSED
        || target == JobStatus.WAITING) {
      throw new IllegalArgumentException(
          "transitionFromPaused expects a non-PAUSED live status; got " + target);
    }
    return booleanMutation(
        "transition_from_paused",
        () -> {
          UpdateResult result =
              ctx.jobs()
                  .updateOne(
                      and(eq(ID, id), eq(STATUS, "PAUSED")),
                      combine(
                          set(STATUS, target.name()),
                          set(PAUSED_FROM_STATUS, null),
                          set(UPDATED_AT, DocumentMapper.toDate(Instant.now())),
                          inc(VERSION, 1)));
          return result.getModifiedCount() > 0;
        });
  }

  @Override
  public JobStatus transitionFromPausedAtomic(UUID id) {
    return mutation(
        "transition_from_paused_atomic",
        () -> {
          Document before =
              ctx.jobs()
                  .findOneAndUpdate(
                      and(eq(ID, id), eq(STATUS, "PAUSED"), MongoStoreContext.resumable()),
                      // Use an update pipeline so MongoDB restores the pre-pause status from the
                      // same matched document in this atomic transition. A read followed by a
                      // separate update could race with another worker resuming or claiming the
                      // job.
                      List.of(
                          new Document(
                              "$set",
                              new Document()
                                  .append(STATUS, MongoStoreContext.resumedStatus())
                                  .append(PAUSED_FROM_STATUS, null)
                                  .append(UPDATED_AT, new Date())
                                  .append(
                                      VERSION, new Document("$add", List.of("$" + VERSION, 1))))),
                      new FindOneAndUpdateOptions().returnDocument(ReturnDocument.BEFORE));
          if (before == null) {
            Document paused = ctx.jobs().find(and(eq(ID, id), eq(STATUS, "PAUSED"))).first();
            if (paused != null && !MongoStoreContext.resumable(paused.get(PAUSED_FROM_STATUS))) {
              throw new IllegalStateException(
                  "Job "
                      + id
                      + " was paused from status "
                      + paused.get(PAUSED_FROM_STATUS)
                      + ", which this version of Ratchet does not know. Resume it on a node that"
                      + " runs the version that paused it.");
            }
            return null;
          }
          String pausedFrom = before.getString(PAUSED_FROM_STATUS);
          return pausedFrom != null ? JobStatus.valueOf(pausedFrom) : JobStatus.PENDING;
        });
  }

  private static Bson fenced(Bson filter, Long expectedClaimSeq) {
    return expectedClaimSeq == null ? filter : and(filter, eq(CLAIM_SEQ, expectedClaimSeq));
  }

  private void runMutation(String operation, Runnable mutation) {
    ctx.timedStoreOperation(
        operation,
        () -> {
          mutation.run();
          return Boolean.TRUE;
        },
        ignored -> "success");
  }

  private String retryParentStatus(ClientSession session, UUID batchId) {
    Document parent =
        ctx.jobs()
            .findOneAndUpdate(
                session,
                and(eq(ID, batchId), in(STATUS, "PENDING", "PAUSED")),
                inc(VERSION, 1),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
    return parent == null ? null : parent.getString(STATUS);
  }

  private void pauseRetriedChild(ClientSession session, Document job) {
    if ("PAUSED".equals(retryParentStatus(session, job.get("depends_on", UUID.class)))) {
      ctx.jobs()
          .updateOne(
              session,
              eq(ID, job.get(ID)),
              combine(set(STATUS, "PAUSED"), set(PAUSED_FROM_STATUS, "PENDING"), inc(VERSION, 1)));
    }
  }

  private boolean retryEligible(ClientSession session, Document job) {
    if (job == null || "BATCH_PARENT".equals(job.getString(JOB_TYPE))) {
      return false;
    }
    if (!"BATCH_CHILD".equals(job.getString(JOB_TYPE))) {
      return true;
    }
    UUID batchId = job.get("depends_on", UUID.class);
    return batchId != null
        && retryParentStatus(session, batchId) != null
        && ctx.batches()
                .find(session, and(eq(ID, batchId), eq("completion_processed", false)))
                .first()
            != null;
  }

  private record Failures(int count, long durationMs) {
    static Failures of(Document job) {
      Number duration = (Number) job.get(EXECUTION_DURATION_MS);
      return new Failures(1, JobCompletionPlan.batchContributionMs(duration));
    }

    Failures plus(Failures other) {
      return new Failures(count + other.count, durationMs + other.durationMs);
    }
  }

  private static Document counterOrZero(String field) {
    return new Document("$ifNull", List.of("$" + field, 0));
  }

  private void decrementRetryFailures(ClientSession session, UUID batchId, Failures failed) {
    Document failures =
        new Document(
            "$max",
            List.of(
                0,
                new Document("$subtract", List.of(counterOrZero("failed_items"), failed.count()))));
    Document time =
        new Document(
            "$max",
            List.of(
                0L,
                new Document(
                    "$subtract", List.of(counterOrZero(CHILD_RUN_TIME_MS), failed.durationMs()))));
    // The version write fences concurrent completion even when the count is already zero.
    ctx.batches()
        .updateOne(
            session,
            and(eq(ID, batchId), eq("completion_processed", false)),
            List.of(
                new Document(
                    "$set",
                    new Document("failed_items", failures)
                        .append(CHILD_RUN_TIME_MS, time)
                        .append(
                            VERSION, new Document("$add", List.of(counterOrZero(VERSION), 1))))));
  }

  private boolean transactionalStatusMutation(
      UUID id, JobStatus status, Function<ClientSession, UpdateResult> mutation) {
    return transactionalStatusMutation(id, status, null, mutation);
  }

  private boolean transactionalStatusMutation(
      UUID id,
      JobStatus status,
      @Nullable Instant keyHeldUntil,
      Function<ClientSession, UpdateResult> mutation) {
    try (ClientSession session = ctx.startSession()) {
      TransactionBody<Boolean> body =
          () -> {
            Document claim =
                keyHeldUntil == null
                    ? null
                    : ctx.jobs()
                        .find(session, and(eq(ID, id), eq(STATUS, "RUNNING")))
                        .projection(new Document(PICKED_BY, 1).append(CLAIM_SEQ, 1))
                        .first();
            if (keyHeldUntil != null && claim == null) return false;
            UpdateResult result = mutation.apply(session);
            if (result.getModifiedCount() == 0) {
              return false;
            }
            if (status == JobStatus.CANCELED) {
              Document canceled = ctx.jobs().find(session, eq(ID, id)).first();
              if (canceled != null) {
                MongoExecutionAuditOperations.acceptCancel(
                    ctx,
                    session,
                    id,
                    canceled.get(CANCELED_CLAIM_SEQ),
                    canceled.getDate(TERMINATED_AT));
              }
              if (canceled != null && "BATCH_CHILD".equals(canceled.getString("job_type"))) {
                UUID batchId = canceled.get("depends_on", UUID.class);
                if (batchId != null) {
                  long counted =
                      ctx.batches()
                          .updateOne(session, eq(ID, batchId), inc("failed_items", 1))
                          .getMatchedCount();
                  if (counted != 1) throw new IllegalStateException("Batch not found: " + batchId);
                }
              }
            }
            reservations.syncForStoredJob(session, id, status, keyHeldUntil, claim);
            return true;
          };
      if (status == JobStatus.CANCELED) {
        // The claim-time parent check reads majority, so cancellation must commit with majority.
        // Do not undo an unacknowledged cancel: it is the requested outcome, and batch recovery
        // finishes the child cascade if the parent is CANCELED while its batch is still open.
        return session.withTransaction(
            body,
            TransactionOptions.builder()
                .readPreference(ReadPreference.primary())
                .writeConcern(ctx.claimWriteConcern())
                .build());
      }
      return session.withTransaction(body, TRANSACTION_OPTIONS);
    }
  }

  private boolean booleanMutation(String operation, BooleanSupplier mutation) {
    return ctx.timedStoreOperation(
        operation, mutation::getAsBoolean, updated -> updated ? "updated" : "miss");
  }

  private int intMutation(String operation, IntSupplier mutation) {
    return ctx.timedStoreOperation(
        operation, mutation::getAsInt, updated -> updated > 0 ? "updated" : "miss");
  }

  private <T> T mutation(String operation, Supplier<T> mutation) {
    return ctx.timedStoreOperation(
        operation, mutation, result -> result == null ? "miss" : "updated");
  }

  private static Date terminalDate(JobStatus status, Instant now) {
    return MongoStoreContext.TERMINAL_STATUSES.contains(status.name())
        ? DocumentMapper.toDate(now)
        : null;
  }

  @Override
  public boolean cancelRunningJob(UUID id, @Nullable Instant keyHeldUntil) {
    return cancelJob(id, true, keyHeldUntil);
  }

  @Override
  public boolean releaseBusinessKeyHold(UUID jobId, long claimSeq) {
    return reservations.releaseBusinessKeyHold(jobId, claimSeq);
  }
}
