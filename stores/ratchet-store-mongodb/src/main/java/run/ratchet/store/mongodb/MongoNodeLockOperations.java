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

import static com.mongodb.client.model.Aggregates.group;
import static com.mongodb.client.model.Aggregates.match;
import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.exists;
import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Filters.or;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.inc;
import static com.mongodb.client.model.Updates.set;
import static com.mongodb.client.model.Updates.setOnInsert;
import static run.ratchet.store.mongodb.MongoFieldNames.EXPIRES_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.HEARTBEAT_TS;
import static run.ratchet.store.mongodb.MongoFieldNames.HELD_BY_NODE;
import static run.ratchet.store.mongodb.MongoFieldNames.HELD_UNTIL;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.LOCKED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.OWNER_NODE;
import static run.ratchet.store.mongodb.MongoFieldNames.STARTED_AT;
import static run.ratchet.store.mongodb.MongoStoreContext.TRANSACTION_OPTIONS;
import static run.ratchet.store.util.LockValidation.requireLockName;
import static run.ratchet.store.util.LockValidation.requirePositiveDuration;

import com.mongodb.MongoCommandException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.UpdateResult;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jboss.logging.Logger;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.NodeStore;

/**
 * Distributed locks (scheduler_lock) + node heartbeats (scheduler_node) + a server-clock probe.
 *
 * <p>tryLock uses a conditional upsert with the database clock: the {@code lt(EXPIRES_AT, now)}
 * filter lets an expired lock be overwritten atomically; a live one triggers the duplicate-key
 * path. Heartbeat upsert ensures a node row exists with {@code started_at} set on first write only.
 */
final class MongoNodeLockOperations implements LockStore, NodeStore {

  private static final Logger log = Logger.getLogger(MongoNodeLockOperations.class);
  private static final String CLEANUP_FENCE = "cleanup_fence";
  private static final int DUPLICATE_KEY_ERROR_CODE = 11000;
  private static final int INACTIVE_NODE_WARNING_THRESHOLD = 1000;

  private final MongoStoreContext ctx;

  // Source of the lock clock. Production reads the database server time; tests pin it to a fixed
  // instant to reproduce two renewals computing the same millisecond expiry.
  private Supplier<Instant> lockClock = this::getDatabaseTime;

  MongoNodeLockOperations(MongoStoreContext ctx) {
    this.ctx = ctx;
  }

  void setLockClock(Supplier<Instant> clock) {
    this.lockClock = clock == null ? this::getDatabaseTime : clock;
  }

  @Override
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    requireLockName(name);
    requirePositiveDuration(ttl, "ttl");
    Objects.requireNonNull(nodeId, "nodeId");
    return ctx.reportingTransientFailures("try lock", () -> acquireLock(name, ttl, nodeId));
  }

  private boolean acquireLock(String name, Duration ttl, String nodeId) {
    Instant nowInstant = lockClock.get();
    Date now = DocumentMapper.toDate(nowInstant);
    Date expiresAt = DocumentMapper.toDate(nowInstant.plus(ttl));

    try {
      Document result =
          ctx.locks()
              .findOneAndUpdate(
                  and(eq(ID, name), or(lt(EXPIRES_AT, now), eq(OWNER_NODE, nodeId))),
                  combine(
                      set(OWNER_NODE, nodeId),
                      set(LOCKED_AT, now),
                      set(EXPIRES_AT, expiresAt),
                      setOnInsert(ID, name)),
                  new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER));
      return result != null && nodeId.equals(result.getString(OWNER_NODE));
    } catch (MongoCommandException e) {
      if (e.getErrorCode() == DUPLICATE_KEY_ERROR_CODE) {
        return false;
      }
      throw e;
    }
  }

  @Override
  public void unlock(String name, String nodeId) {
    requireLockName(name);
    Objects.requireNonNull(nodeId, "nodeId");
    ctx.reportingTransientFailures("unlock", () -> ctx.locks().deleteOne(leaseOwner(name, nodeId)));
  }

  int deleteLease(ClientSession session, String name, String storedOwner) {
    return (int) ctx.locks().deleteOne(session, leaseOwner(name, storedOwner)).getDeletedCount();
  }

  private static Bson leaseOwner(String name, String nodeId) {
    return and(eq(ID, name), eq(OWNER_NODE, nodeId));
  }

  @Override
  public boolean renewLock(String name, Duration extension, String nodeId) {
    requireLockName(name);
    requirePositiveDuration(extension, "extension");
    Objects.requireNonNull(nodeId, "nodeId");
    return ctx.reportingTransientFailures("renew lock", () -> extendLock(name, extension, nodeId));
  }

  private boolean extendLock(String name, Duration extension, String nodeId) {
    Date newExpiry = DocumentMapper.toDate(lockClock.get().plus(extension));
    UpdateResult result =
        ctx.locks()
            .updateOne(and(eq(ID, name), eq(OWNER_NODE, nodeId)), set(EXPIRES_AT, newExpiry));
    // Match, not modify: with millisecond-precision expiry two renewals in the same millisecond
    // compute the same expires_at, so the second matches the owned lock but changes nothing. A
    // matched row means the caller still owns a renewable lock; the owner filter keeps an unowned
    // lock returning false.
    return result.getMatchedCount() > 0;
  }

  @Override
  public void upsertHeartbeat(String nodeId, Instant ts) {
    Date tsDate = DocumentMapper.toDate(ts);
    ctx.reportingTransientFailures(
        "upsert heartbeat",
        () ->
            ctx.nodes()
                .updateOne(
                    eq(ID, nodeId),
                    combine(set(HEARTBEAT_TS, tsDate), setOnInsert(STARTED_AT, tsDate)),
                    new UpdateOptions().upsert(true)));
  }

  @Override
  public Optional<NodeEntity> findNodeById(String nodeId) {
    Document doc = ctx.nodes().find(eq(ID, nodeId)).first();
    return doc == null ? Optional.empty() : Optional.of(DocumentMapper.toNodeEntity(doc));
  }

  @Override
  public List<NodeEntity> findInactiveNodesSince(Instant cutoff) {
    List<NodeEntity> results = new ArrayList<>();
    for (Document doc : ctx.nodes().find(lt(HEARTBEAT_TS, DocumentMapper.toDate(cutoff)))) {
      results.add(DocumentMapper.toNodeEntity(doc));
      if (results.size() == INACTIVE_NODE_WARNING_THRESHOLD + 1) {
        log.warnf(
            "MongoDB inactive-node query since %s returned more than %d rows",
            cutoff, INACTIVE_NODE_WARNING_THRESHOLD);
      }
    }
    return results;
  }

  @Override
  public List<NodeEntity> findAllNodes(int limit) {
    if (limit <= 0) {
      return List.of();
    }
    List<NodeEntity> results = new ArrayList<>();
    for (Document doc : ctx.nodes().find().sort(Sorts.descending(HEARTBEAT_TS)).limit(limit)) {
      results.add(DocumentMapper.toNodeEntity(doc));
    }
    return results;
  }

  @Override
  public int deleteInactiveNodesSince(Instant cutoff) {
    DeleteResult result = ctx.nodes().deleteMany(lt(HEARTBEAT_TS, DocumentMapper.toDate(cutoff)));
    return (int) result.getDeletedCount();
  }

  @Override
  public int deleteInactiveNodesByIds(Collection<String> nodeIds) {
    if (nodeIds.isEmpty()) {
      return 0;
    }
    var remaining = new LinkedHashSet<>(nodeIds);
    List<String> heldNodeIds =
        ctx.businessKeyReservations()
            .distinct(
                HELD_BY_NODE,
                MongoBusinessKeyReservations.queueReservations(
                    and(in(HELD_BY_NODE, remaining), exists(HELD_UNTIL))),
                String.class)
            .into(new ArrayList<>());
    remaining.removeAll(heldNodeIds);
    if (remaining.isEmpty()) {
      return 0;
    }
    DeleteResult result = ctx.nodes().deleteMany(in(ID, remaining));
    return (int) result.getDeletedCount();
  }

  @Override
  public int deleteInactiveNodesByIds(Collection<String> nodeIds, Instant cutoff) {
    if (nodeIds.isEmpty()) return 0;
    Bson stale = heartbeatBefore(cutoff);
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            var remaining = new LinkedHashSet<>(nodeIds);
            List<String> heldNodeIds =
                ctx.businessKeyReservations()
                    .aggregate(
                        session,
                        List.of(
                            match(
                                MongoBusinessKeyReservations.queueReservations(
                                    and(in(HELD_BY_NODE, remaining), exists(HELD_UNTIL)))),
                            group("$" + HELD_BY_NODE)))
                    .map(hold -> hold.getString(ID))
                    .into(new ArrayList<>());
            remaining.removeAll(heldNodeIds);
            if (remaining.isEmpty()) return 0;
            return (int)
                ctx.nodes().deleteMany(session, and(in(ID, remaining), stale)).getDeletedCount();
          },
          TRANSACTION_OPTIONS);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete inactive nodes by id", e);
    }
  }

  static List<String> fenceInactiveNodes(
      MongoStoreContext ctx, ClientSession session, List<String> nodeIds, Instant cutoff) {
    Bson stale = heartbeatBefore(cutoff);
    var inactive = new ArrayList<String>();
    for (String nodeId : nodeIds) {
      // A predicate read alone could use an older snapshot. A real write conflicts with a
      // concurrent heartbeat, so the driver retries the whole transaction against fresh state.
      if (ctx.nodes()
              .updateOne(session, and(eq(ID, nodeId), stale), inc(CLEANUP_FENCE, 1L))
              .getModifiedCount()
          != 0) {
        inactive.add(nodeId);
      }
    }
    return inactive;
  }

  static Bson heartbeatBefore(Instant cutoff) {
    // Exclude the cutoff's entire BSON millisecond because it can contain a newer heartbeat.
    return lt(HEARTBEAT_TS, DocumentMapper.toDate(cutoff));
  }

  @Override
  public Instant getDatabaseTime() {
    try {
      Document result =
          ctx.database().runCommand(new Document("serverStatus", 1).append("localTime", 1));
      Date localTime = result.getDate("localTime");
      return localTime != null ? localTime.toInstant() : Instant.now();
    } catch (RuntimeException e) {
      log.warn("Could not read MongoDB server time; falling back to local clock", e);
      return Instant.now();
    }
  }
}
