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
import static com.mongodb.client.model.Filters.gt;
import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Filters.nin;
import static com.mongodb.client.model.Filters.not;
import static com.mongodb.client.model.Filters.type;
import static com.mongodb.client.model.Sorts.ascending;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.set;
import static run.ratchet.store.mongodb.MongoFieldNames.ATTEMPT;
import static run.ratchet.store.mongodb.MongoFieldNames.AUDIT_START_FENCE;
import static run.ratchet.store.mongodb.MongoFieldNames.CANCEL_ACCEPTED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_SEQ;
import static run.ratchet.store.mongodb.MongoFieldNames.DURATION_MS;
import static run.ratchet.store.mongodb.MongoFieldNames.ENDED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.ERROR_MESSAGE;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.NODE_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.ORIGINAL_JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.PICKED_BY;
import static run.ratchet.store.mongodb.MongoFieldNames.STARTED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;
import static run.ratchet.store.mongodb.MongoStoreContext.TRANSACTION_OPTIONS;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoWriteException;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.UpdateOptions;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.conversions.Bson;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.spi.ClaimExecutionAuditStore.SucceededExecution;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;

/** Coordinates exact audit identity and cancellation with the MongoDB queue claim. */
final class MongoExecutionAuditOperations {

  private static final String RUNNING = "RUNNING";
  private static final String CANCELED = "CANCELED";
  private static final String CANCEL_MESSAGE =
      "Job was canceled during execution - result discarded";

  private MongoExecutionAuditOperations() {}

  static boolean begin(
      MongoStoreContext ctx,
      UUID executionId,
      UUID jobId,
      long claimSeq,
      String nodeId,
      int attemptNumber,
      Instant startedAt) {
    if (claimSeq <= 0) return false;
    var claim =
        and(eq(ID, jobId), eq(STATUS, RUNNING), eq(CLAIM_SEQ, claimSeq), eq(PICKED_BY, nodeId));
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            // A snapshot read alone cannot order an audit insert against a cancel that does not
            // see the new row yet. Take a real write on the matched claim without changing VERSION.
            if (ctx.jobs()
                    .updateOne(session, claim, set(AUDIT_START_FENCE, UUID.randomUUID()))
                    .getMatchedCount()
                == 0) {
              return false;
            }
            var existing = ctx.executions().find(session, eq(ID, executionId)).first();
            if (existing != null) {
              return jobId.equals(existing.get(JOB_ID))
                  && nodeId.equals(existing.get(NODE_ID))
                  && existing.get(CLAIM_SEQ) instanceof Number sequence
                  && sequence.longValue() == claimSeq;
            }
            if (ctx.executions()
                    .find(session, and(eq(JOB_ID, jobId), eq(CLAIM_SEQ, claimSeq)))
                    .first()
                != null) {
              return false;
            }
            ctx.executions()
                .insertOne(
                    session,
                    new Document(ID, executionId)
                        .append(JOB_ID, jobId)
                        .append(CLAIM_SEQ, claimSeq)
                        .append(NODE_ID, nodeId)
                        .append(ATTEMPT, attemptNumber)
                        .append(STARTED_AT, DocumentMapper.toDate(startedAt))
                        .append(STATUS, RUNNING));
            return true;
          },
          TRANSACTION_OPTIONS);
    } catch (MongoWriteException failure) {
      // The same execution ID may have been recorded concurrently for a different job.
      if (failure.getError().getCategory() == ErrorCategory.DUPLICATE_KEY) return false;
      throw failure;
    }
  }

  static void acceptCancel(
      MongoStoreContext ctx,
      ClientSession session,
      UUID jobId,
      @Nullable Object claimSeq,
      Date acceptedAt) {
    if (!(claimSeq instanceof Number sequence) || sequence.longValue() <= 0) return;
    ctx.executions()
        .updateOne(
            session,
            and(
                eq(JOB_ID, jobId),
                eq(CLAIM_SEQ, sequence.longValue()),
                eq(STATUS, RUNNING),
                eq(CANCEL_ACCEPTED_AT, null)),
            set(CANCEL_ACCEPTED_AT, acceptedAt));
  }

  static boolean finish(
      MongoStoreContext ctx, UUID executionId, UUID jobId, long claimSeq, Instant endedAt) {
    if (claimSeq <= 0) return false;
    var identity = and(eq(ID, executionId), eq(JOB_ID, jobId), eq(CLAIM_SEQ, claimSeq));
    var executions = ctx.executions().withReadPreference(ReadPreference.primary());
    if (executions
            .updateOne(and(identity, markedRunning()), canceledAt(DocumentMapper.toDate(endedAt)))
            .getMatchedCount()
        == 1) {
      return true;
    }
    return executions
            .find(and(identity, eq(STATUS, CANCELED), type(CANCEL_ACCEPTED_AT, BsonType.DATE_TIME)))
            .projection(new Document(ID, 1))
            .first()
        != null;
  }

  static boolean hasClaimAfter(MongoStoreContext ctx, UUID jobId, long claimSeq) {
    if (claimSeq <= 0) return false;
    var newer = gt(CLAIM_SEQ, claimSeq);
    try {
      return hasCommittedMatch(ctx.jobs(), and(eq(ID, jobId), newer))
          || hasCommittedMatch(ctx.archives(), and(eq(ORIGINAL_JOB_ID, jobId), newer))
          || hasCommittedMatch(ctx.executions(), and(eq(JOB_ID, jobId), newer));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("check for a newer claim", e);
    }
  }

  private static boolean hasCommittedMatch(MongoCollection<Document> collection, Bson filter) {
    return collection
            .withReadPreference(ReadPreference.primary())
            .withReadConcern(ReadConcern.MAJORITY)
            .find(filter)
            .projection(new Document(ID, 1))
            .first()
        != null;
  }

  static boolean finishFailed(
      MongoStoreContext ctx,
      @Nullable ClientSession session,
      FailedExecution execution,
      long claimSeq) {
    if (claimSeq <= 0) return false;
    var failed = execution.toEntity();
    var filter =
        and(
            eq(ID, execution.id()),
            eq(JOB_ID, execution.jobId()),
            eq(CLAIM_SEQ, claimSeq),
            eq(STATUS, RUNNING),
            eq(CANCEL_ACCEPTED_AT, null));
    var update =
        combine(
            set(STATUS, "FAILED"),
            set(ENDED_AT, DocumentMapper.toDate(execution.endedAt())),
            set(DURATION_MS, Math.max(0, failed.getDurationMs())),
            set("error_class", failed.getErrorClass()),
            set(ERROR_MESSAGE, failed.getErrorMessage()));
    var executions = ctx.executions();
    var result =
        session == null
            ? executions.updateOne(filter, update)
            : executions.updateOne(session, filter, update);
    return result.getMatchedCount() == 1;
  }

  static boolean finishSucceeded(
      MongoStoreContext ctx, ClientSession session, SucceededExecution execution, long claimSeq) {
    if (claimSeq <= 0) return false;
    return ctx.executions()
            .updateOne(
                session,
                and(
                    eq(ID, execution.id()),
                    eq(JOB_ID, execution.jobId()),
                    eq(CLAIM_SEQ, claimSeq),
                    eq(STATUS, RUNNING),
                    eq(CANCEL_ACCEPTED_AT, null)),
                combine(
                    set(STATUS, "SUCCEEDED"),
                    set(ENDED_AT, DocumentMapper.toDate(execution.endedAt())),
                    set(DURATION_MS, execution.durationMs())))
            .getMatchedCount()
        == 1;
  }

  static void save(
      MongoStoreContext ctx, @Nullable ClientSession session, JobExecutionEntity execution) {
    Document snapshot = DocumentMapper.toDocument(execution);
    var exactIdentity =
        new Document(JOB_ID, "$" + JOB_ID)
            .append(CLAIM_SEQ, "$" + CLAIM_SEQ)
            .append(NODE_ID, "$" + NODE_ID)
            .append(ATTEMPT, "$" + ATTEMPT)
            .append(STARTED_AT, "$" + STARTED_AT);
    var unmarked =
        new Document(
            "$mergeObjects",
            List.of(
                new Document("$literal", snapshot),
                new Document("$cond", List.of(present(CLAIM_SEQ), exactIdentity, new Document()))));
    // A stale generic history save cannot make an accepted cancellation disappear or overwrite its
    // confirmed end. The execution owner and recovery close that row through the same predicate.
    var update =
        List.<Bson>of(
            new Document(
                "$replaceWith",
                new Document("$cond", List.of(present(CANCEL_ACCEPTED_AT), "$$ROOT", unmarked))));
    var filter = eq(ID, execution.getId());
    var options = new UpdateOptions().upsert(true);
    if (session == null) {
      ctx.executions().updateOne(filter, update, options);
    } else {
      ctx.executions().updateOne(session, filter, update, options);
    }
  }

  private static Document present(String key) {
    return new Document("$ifNull", List.of("$" + key, false));
  }

  static int closeAbandoned(MongoStoreContext ctx, Instant cutoff, Date endedAt, int limit) {
    var aged = and(markedRunning(), lt(CANCEL_ACCEPTED_AT, DocumentMapper.toDate(cutoff)));
    try (var session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            // Exclude live owners before limiting candidates so older live rows cannot starve
            // abandoned executions. Apply the existing stale-node write fence before closing.
            var liveNodes =
                ctx.nodes()
                    .find(session, not(MongoNodeLockOperations.heartbeatBefore(cutoff)))
                    .projection(new Document(ID, 1))
                    .map(node -> node.getString(ID))
                    .into(new ArrayList<>());
            var candidates =
                ctx.executions()
                    .find(session, and(aged, nin(NODE_ID, liveNodes)))
                    .sort(ascending(CANCEL_ACCEPTED_AT))
                    .projection(new Document(ID, 1).append(NODE_ID, 1))
                    .limit(limit)
                    .into(new ArrayList<>());
            if (candidates.isEmpty()) return 0;

            var owners =
                candidates.stream().map(row -> row.getString(NODE_ID)).distinct().sorted().toList();
            var fenced =
                new HashSet<>(
                    MongoNodeLockOperations.fenceInactiveNodes(ctx, session, owners, cutoff));
            var missing = fenceMissingOwners(ctx, session, owners, fenced);
            fenced.addAll(missing);
            var ids =
                candidates.stream()
                    .filter(row -> fenced.contains(row.getString(NODE_ID)))
                    .map(row -> row.get(ID, UUID.class))
                    .toList();
            int closed =
                ids.isEmpty()
                    ? 0
                    : (int)
                        ctx.executions()
                            .updateMany(session, and(aged, in(ID, ids)), canceledAt(endedAt))
                            .getModifiedCount();
            if (!missing.isEmpty()) ctx.nodes().deleteMany(session, in(ID, missing));
            return closed;
          },
          TRANSACTION_OPTIONS);
    }
  }

  private static List<String> fenceMissingOwners(
      MongoStoreContext ctx, ClientSession session, List<String> owners, Set<String> fenced) {
    var missing = new ArrayList<>(owners);
    missing.removeAll(fenced);
    if (missing.isEmpty()) return missing;
    ctx.nodes()
        .find(session, in(ID, missing))
        .projection(new Document(ID, 1))
        .forEach(node -> missing.remove(node.getString(ID)));
    for (String node : missing) {
      // Reserve the absent node ID until the audit changes commit. A concurrent first heartbeat
      // must contend on the same key. This temporary row disappears in the same transaction.
      try {
        ctx.nodes().insertOne(session, new Document(ID, node));
      } catch (MongoWriteException failure) {
        if (failure.getError().getCategory() == ErrorCategory.DUPLICATE_KEY) {
          throw new RatchetTransientStoreException(
              "Node registered during canceled execution recovery", failure);
        }
        throw failure;
      }
    }
    return missing;
  }

  static int closeForNode(MongoStoreContext ctx, String nodeId, Instant endedAt, int limit) {
    if (limit <= 0) return 0;
    var filter = and(eq(NODE_ID, nodeId), markedRunning());
    try (var session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            var ids =
                ctx.executions()
                    .find(session, filter)
                    .sort(ascending(CANCEL_ACCEPTED_AT))
                    .projection(new Document(ID, 1))
                    .limit(limit)
                    .map(row -> row.get(ID, UUID.class))
                    .into(new ArrayList<>());
            if (ids.isEmpty()) return 0;
            long closed =
                ctx.executions()
                    .updateMany(
                        session,
                        and(filter, in(ID, ids)),
                        canceledAt(DocumentMapper.toDate(endedAt)))
                    .getModifiedCount();
            if (closed != ids.size()) {
              throw new RatchetTransientStoreException(
                  "Canceled execution changed during same-node recovery");
            }
            return (int) closed;
          },
          TRANSACTION_OPTIONS);
    }
  }

  private static Bson markedRunning() {
    return and(eq(STATUS, RUNNING), gt(CLAIM_SEQ, 0), type(CANCEL_ACCEPTED_AT, BsonType.DATE_TIME));
  }

  private static List<Bson> canceledAt(Date endedAt) {
    var duration = new Document("$subtract", List.of(endedAt, "$" + STARTED_AT));
    return List.of(
        new Document(
            "$set",
            new Document(STATUS, CANCELED)
                .append(ENDED_AT, endedAt)
                .append(DURATION_MS, new Document("$max", List.of(0L, duration)))
                .append(ERROR_MESSAGE, CANCEL_MESSAGE)));
  }
}
