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
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.inc;
import static com.mongodb.client.model.Updates.set;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_TOKEN;
import static run.ratchet.store.mongodb.MongoFieldNames.EXECUTION_START_TIME;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.PICKED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.PICKED_BY;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.UPDATED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.VERSION;

import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.UpdateManyModel;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.WriteModel;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import org.bson.Document;
import org.bson.conversions.Bson;
import run.ratchet.api.Nullable;

/**
 * Gives back jobs whose claim failed after its write may have reached the server, so they do not
 * stay RUNNING under a live node that never received them. A release that fails is kept and retried
 * before the next claim.
 */
final class MongoClaimRecovery {
  /** A job and the exact version it had when selected; null when the document has none. */
  record Candidate(UUID id, @Nullable Object version) {
    Candidate(Document doc) {
      this(doc.get(ID, UUID.class), doc.get(VERSION));
    }

    Bson filter(Bson guard) {
      // An explicit $eq compares any stored value literally, so an unchanged job always matches.
      return and(eq(ID, id), guard, new Document(VERSION, new Document("$eq", version)));
    }

    /** Sets the version because an increment fails on a malformed one and would block recovery. */
    Bson nextVersion() {
      return set(VERSION, version instanceof Number number ? number.intValue() + 1 : 1);
    }
  }

  static final class Attempt {
    final UUID token = UUID.randomUUID();
    private final String nodeId;
    private List<Candidate> candidates;

    Attempt(String nodeId) {
      this.nodeId = nodeId;
    }

    void beforeWrite(List<Candidate> candidates) {
      this.candidates = candidates;
    }
  }

  private final MongoStoreContext ctx;
  private final ReentrantLock lock = new ReentrantLock();
  private final ArrayDeque<Attempt> failed = new ArrayDeque<>();
  private volatile boolean pending;

  MongoClaimRecovery(MongoStoreContext ctx) {
    this.ctx = ctx;
  }

  <T> T execute(
      String nodeId, String operation, Function<Attempt, T> action, Function<T, String> outcome) {
    Attempt attempt = new Attempt(nodeId);
    try {
      return ctx.timedStoreOperationWithBestEffortMetrics(
          operation, () -> action.apply(attempt), outcome);
    } catch (RuntimeException | Error failure) {
      if (attempt.candidates != null) {
        lock.lock();
        try {
          failed.addLast(attempt);
          pending = true;
          giveBack(attempt);
          failed.removeLast();
          pending = !failed.isEmpty();
        } catch (RuntimeException releaseFailure) {
          if (releaseFailure != failure) failure.addSuppressed(releaseFailure);
        } catch (Error releaseError) {
          if (releaseError != failure) releaseError.addSuppressed(failure);
          throw releaseError;
        } finally {
          lock.unlock();
        }
      }
      throw failure;
    }
  }

  void retryFailedClaims() {
    if (!pending) return;
    lock.lock();
    try {
      while (!failed.isEmpty()) {
        giveBack(failed.getFirst());
        failed.removeFirst();
      }
      pending = false;
    } catch (RuntimeException failure) {
      throw ctx.translateTransientStoreException("release failed claim", failure);
    } finally {
      lock.unlock();
    }
  }

  private void giveBack(Attempt attempt) {
    List<WriteModel<Document>> writes = new ArrayList<>();
    // Fence delayed writes before releasing any jobs already claimed by this attempt.
    for (Candidate candidate : attempt.candidates) {
      writes.add(
          new UpdateOneModel<>(candidate.filter(eq(STATUS, "PENDING")), candidate.nextVersion()));
    }
    List<UUID> ids = attempt.candidates.stream().map(Candidate::id).toList();
    writes.add(
        new UpdateManyModel<>(
            and(
                in(ID, ids),
                eq(PICKED_BY, attempt.nodeId),
                eq(CLAIM_TOKEN, attempt.token),
                eq(STATUS, "RUNNING")),
            combine(
                set(STATUS, "PENDING"),
                set(PICKED_BY, null),
                set(PICKED_AT, null),
                set(EXECUTION_START_TIME, null),
                set(UPDATED_AT, DocumentMapper.toDate(Instant.now())),
                inc(VERSION, 1))));
    if (!ctx.jobs()
        .withWriteConcern(ctx.claimWriteConcern())
        .bulkWrite(writes, new BulkWriteOptions().ordered(true))
        .wasAcknowledged()) {
      throw new IllegalStateException("Claim release was not acknowledged");
    }
  }
}
