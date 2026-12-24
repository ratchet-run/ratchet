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
import static run.ratchet.store.mongodb.MongoFieldNames.*;
import static run.ratchet.store.mongodb.MongoFieldNames.CANCEL_ACCEPTED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_SEQ;
import static run.ratchet.store.mongodb.MongoFieldNames.HELD_UNTIL;
import static run.ratchet.store.mongodb.MongoStoreContext.TRANSACTION_OPTIONS;

import com.mongodb.MongoCommandException;
import com.mongodb.ReadPreference;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.UpdateOptions;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.bson.BsonNumber;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jboss.logging.Logger;
import run.ratchet.store.migration.internal.LegacyTagNormalization;
import run.ratchet.store.util.BusinessKeyReservations;

/** Creates MongoDB collections and indexes required by the Ratchet scheduler at startup. */
class MongoCollectionInitializer {

  private static final Logger log = Logger.getLogger(MongoCollectionInitializer.class);

  private static final String JOB_TAG_MIGRATION = "normalize-job-tags-v1";

  private final MongoDatabase database;
  private final Supplier<ClientSession> sessions;

  MongoCollectionInitializer(MongoDatabase database, MongoClient client) {
    this(database, client::startSession);
  }

  MongoCollectionInitializer(MongoDatabase database, Supplier<ClientSession> sessions) {
    this.database = database;
    this.sessions = Objects.requireNonNull(sessions);
  }

  private boolean creating = true;
  private Set<String> existingCollections = Set.of();
  private Map<String, List<Document>> indexesByCollection = new HashMap<>();

  private void createIndex(MongoCollection<Document> coll, Bson keys, String name) {
    createIndex(coll, keys, new IndexOptions().name(name));
  }

  private void createIndex(MongoCollection<Document> coll, Bson keys, IndexOptions options) {
    if (!creating) {
      // Creation tolerates optional-index errors so the scheduler remains available; validation
      // deliberately requires the full declared index shape.
      validateIndex(coll, keys, options);
      return;
    }
    try {
      coll.createIndex(keys, options);
    } catch (MongoCommandException e) {
      log.warnf(
          e,
          "Index creation error: %s on %s",
          options.getName(),
          coll.getNamespace().getCollectionName());
    }
  }

  /**
   * Creates an index whose keys changed in a later version. An older database has the index under
   * the same name with other keys; MongoDB rejects the new key shape for that name
   * (IndexOptionsConflict 85 / IndexKeySpecsConflict 86), so replace it.
   */
  void createReshapedIndex(MongoCollection<Document> coll, Bson keys, String name) {
    if (creating) {
      try {
        coll.createIndex(keys, new IndexOptions().name(name));
        return;
      } catch (MongoCommandException e) {
        if (e.getErrorCode() != 85 && e.getErrorCode() != 86) {
          log.warnf(e, "Index creation error: %s on %s", name, coll.getNamespace());
          return;
        }
        try {
          coll.dropIndex(name);
        } catch (MongoCommandException dropFailure) {
          if (dropFailure.getErrorCode() != 27) {
            throw dropFailure;
          }
        }
      }
    }
    createIndex(coll, keys, name);
  }

  private void createRequiredIndex(
      MongoCollection<Document> coll, Bson keys, IndexOptions options) {
    if (!creating) {
      validateIndex(coll, keys, options);
      return;
    }
    try {
      coll.createIndex(keys, options);
    } catch (MongoCommandException e) {
      throw new IllegalStateException(
          "Required MongoDB index "
              + options.getName()
              + " could not be created on "
              + coll.getNamespace().getCollectionName(),
          e);
    }
  }

  private void backfillIdempotencyKeys() {
    var migrations = database.getCollection("scheduler_store_migration");
    if (migrations.find(eq("_id", "permanent-idempotency-v1")).first() != null) return;
    var ledger = database.getCollection(MongoIdempotencyKeys.COLLECTION);
    // Old deployments must be stopped during upgrade: keys no longer in scheduler_job cannot be
    // recovered.
    for (Document job :
        database
            .getCollection("scheduler_job")
            .find()
            .projection(
                new Document("_id", 1).append("idempotency_key", 1).append("created_at", 1))) {
      String key = job.getString("idempotency_key");
      if (key == null) throw new IllegalStateException("Stored job has no idempotency key");
      ledger.updateOne(
          and(eq("_id", key), eq("original_job_id", job.get("_id"))),
          new Document("$setOnInsert", new Document("reserved_at", job.getDate("created_at"))),
          new UpdateOptions().upsert(true));
    }
    migrations.updateOne(
        eq("_id", "permanent-idempotency-v1"),
        new Document("$setOnInsert", new Document("completed_at", new Date())),
        new UpdateOptions().upsert(true));
  }

  private void normalizeJobTags() {
    var primary = database.withReadPreference(ReadPreference.primary());
    var migrations = primary.getCollection("scheduler_store_migration");
    var marker = eq("_id", JOB_TAG_MIGRATION);
    if (migrations.find(marker).first() != null) return;
    for (String name : List.of("scheduler_job", "scheduler_recurring_job")) {
      var collection = primary.getCollection(name);
      try (var cursor =
          collection
              .find(new Document(TAGS + ".0", new Document("$exists", true)))
              .projection(new Document(TAGS, 1))
              .iterator()) {
        while (cursor.hasNext()) {
          var row = cursor.next();
          var original = row.getList(TAGS, String.class);
          if (original.contains(null)) {
            throw new IllegalStateException(
                "Null tag in "
                    + name
                    + " document "
                    + row.get("_id")
                    + ". Reconcile the stored tags and worker filters before retrying the"
                    + " migration.");
          }
          var normalized = LegacyTagNormalization.normalize(original);
          if (original.equals(normalized)) continue;
          var id = eq("_id", row.get("_id"));
          var result =
              collection.updateOne(
                  and(id, eq(TAGS, original)),
                  new Document("$set", new Document(TAGS, normalized)));
          if (result.getMatchedCount() == 0) {
            // Another initializer may already have normalized the same document.
            var current = collection.find(id).projection(new Document(TAGS, 1)).first();
            if (current != null && !normalized.equals(current.get(TAGS))) {
              throw new IllegalStateException(
                  "Job tags changed during migration. Stop Ratchet writers and retry.");
            }
          }
        }
      }
    }
    migrations.updateOne(
        marker,
        new Document("$setOnInsert", new Document("completed_at", new Date())),
        new UpdateOptions().upsert(true));
  }

  void initialize() {
    initialize(true);
  }

  /** Verifies existing collections, indexes, and data-migration markers without writing. */
  void validate() {
    initialize(false);
  }

  private void initialize(boolean create) {
    creating = create;
    indexesByCollection = new HashMap<>();
    existingCollections = create ? Set.of() : database.listCollectionNames().into(new HashSet<>());
    log.debug("Initializing MongoDB collections and indexes");
    createJobIndexes();
    createRequiredIndex(
        database.getCollection("scheduler_job_completion_receipt"),
        Indexes.ascending(JOB_ID, COMPLETION_TOKEN),
        new IndexOptions().name("uq_job_completion_receipt").unique(true));
    createBusinessKeyReservationIndexes();
    createRecurringJobIndexes();
    if (creating) {
      backfillBusinessKeyReservations();
      backfillIdempotencyKeys();
      normalizeJobTags();
      MongoTagMigration.migrate(database, sessions);
    } else {
      validateDataMigrations();
    }
    createRecurringJobArchiveIndexes();
    createBatchIndexes();
    createRequiredIndex(
        database.getCollection("scheduler_partition_set"),
        Indexes.ascending("set_key"),
        new IndexOptions().name("uq_partition_set_key").unique(true));
    createRequiredIndex(
        database.getCollection("scheduler_partition"),
        Indexes.ascending("set_id", "partition_index"),
        new IndexOptions().name("uq_partition_index").unique(true));
    createRequiredIndex(
        database.getCollection("scheduler_partition"),
        Indexes.ascending("child_job_id"),
        new IndexOptions().name("idx_partition_child"));
    createIndex(
        database.getCollection("scheduler_batch"),
        Indexes.ascending("partition_set_id"),
        "idx_batch_partition_set");
    createBatchMetricsIndexes();
    createExecutionIndexes();
    createLogIndexes();
    createArchiveIndexes();
    createLockIndexes();
    createNodeIndexes();
    createWorkflowConditionIndexes();
    createResourceLimitIndexes();
    createResourcePermitIndexes();
    createResourceWaiterIndexes();
    createJobPropertiesIndexes();
    createJobExtensionStateIndexes();
    createRequiredIndex(
        database.getCollection("scheduler_event_outbox"),
        Indexes.ascending("created_at", "_id"),
        new IndexOptions().name("idx_event_outbox_created"));
  }

  private void validateDataMigrations() {
    var migrations =
        database
            .withReadPreference(ReadPreference.primary())
            .getCollection("scheduler_store_migration");
    for (String id :
        List.of("permanent-idempotency-v1", JOB_TAG_MIGRATION, MongoTagMigration.MARKER)) {
      if (migrations.find(eq("_id", id)).first() == null) {
        throw new IllegalStateException(
            "MongoDB Ratchet schema validation requires completed data migration "
                + id
                + " in scheduler_store_migration");
      }
    }
  }

  private void validateIndex(MongoCollection<Document> coll, Bson keys, IndexOptions options) {
    String collection = coll.getNamespace().getCollectionName();
    if (!existingCollections.contains(collection)) {
      throw new IllegalStateException(
          "MongoDB Ratchet schema validation is missing collection " + collection);
    }
    Document actual = findIndex(coll, options.getName());
    if (actual == null) {
      throw new IllegalStateException(
          "MongoDB Ratchet schema validation is missing index "
              + options.getName()
              + " on "
              + collection);
    }
    boolean keysMatch = indexKeysEqual(keys, actual.get("key"), coll);
    boolean uniqueMatches = options.isUnique() == Boolean.TRUE.equals(actual.getBoolean("unique"));
    boolean partialMatches =
        bsonEquals(
            options.getPartialFilterExpression(), actual.get("partialFilterExpression"), coll);
    boolean expiryMatches =
        Objects.equals(
            options.getExpireAfter(TimeUnit.SECONDS), number(actual.get("expireAfterSeconds")));
    if (!keysMatch || !uniqueMatches || !partialMatches || !expiryMatches) {
      throw new IllegalStateException(
          "MongoDB Ratchet schema validation found incompatible index "
              + options.getName()
              + " on "
              + collection);
    }
  }

  private Document findIndex(MongoCollection<Document> collection, String name) {
    List<Document> indexes =
        indexesByCollection.computeIfAbsent(
            collection.getNamespace().getCollectionName(),
            ignored -> collection.listIndexes().into(new ArrayList<>()));
    for (Document index : indexes) {
      if (name.equals(index.getString("name"))) {
        return index;
      }
    }
    return null;
  }

  private static boolean bsonEquals(Bson expected, Object actual, MongoCollection<Document> coll) {
    if (expected == null || actual == null) {
      return expected == null && actual == null;
    }
    return actual instanceof Document document
        && expected.toBsonDocument(Document.class, coll.getCodecRegistry()).entrySet().stream()
            .toList()
            .equals(
                document.toBsonDocument(Document.class, coll.getCodecRegistry()).entrySet().stream()
                    .toList());
  }

  private static boolean indexKeysEqual(
      Bson expected, Object actual, MongoCollection<Document> collection) {
    if (expected == null || actual == null) {
      return expected == null && actual == null;
    }
    if (!(actual instanceof Document actualDocument)) {
      return false;
    }
    var expectedEntries =
        expected.toBsonDocument(Document.class, collection.getCodecRegistry()).entrySet();
    var actualEntries =
        actualDocument.toBsonDocument(Document.class, collection.getCodecRegistry()).entrySet();
    if (expectedEntries.size() != actualEntries.size()) {
      return false;
    }
    var expectedIterator = expectedEntries.iterator();
    var actualIterator = actualEntries.iterator();
    while (expectedIterator.hasNext()) {
      var expectedEntry = expectedIterator.next();
      var actualEntry = actualIterator.next();
      if (!expectedEntry.getKey().equals(actualEntry.getKey())
          || !indexKeyValueEquals(expectedEntry.getValue(), actualEntry.getValue())) {
        return false;
      }
    }
    return true;
  }

  static boolean indexKeyValueEquals(BsonValue expected, BsonValue actual) {
    if (expected.isNumber() && actual.isNumber()) {
      BigDecimal expectedDirection = exactIndexDirection(expected.asNumber());
      BigDecimal actualDirection = exactIndexDirection(actual.asNumber());
      return expectedDirection != null
          && actualDirection != null
          && (expectedDirection.compareTo(BigDecimal.ONE) == 0
              || expectedDirection.compareTo(BigDecimal.ONE.negate()) == 0)
          && expectedDirection.compareTo(actualDirection) == 0;
    }
    return expected.equals(actual);
  }

  private static BigDecimal exactIndexDirection(BsonNumber value) {
    return switch (value.getBsonType()) {
      case INT32 -> BigDecimal.valueOf(value.intValue());
      case INT64 -> BigDecimal.valueOf(value.longValue());
      case DOUBLE -> {
        double number = value.doubleValue();
        yield Double.isFinite(number) ? BigDecimal.valueOf(number) : null;
      }
      case DECIMAL128 -> {
        var decimal = value.decimal128Value();
        yield decimal.isFinite() ? decimal.bigDecimalValue() : null;
      }
      default -> null;
    };
  }

  private static Long number(Object value) {
    return value instanceof Number number ? number.longValue() : null;
  }

  private void createBusinessKeyReservationIndexes() {
    var coll = database.getCollection("scheduler_business_key_reservation");
    // _id is the globally unique business key. This owner lookup makes terminal/cancel cleanup
    // efficient without weakening the single cross-type serialization point.
    createRequiredIndex(
        coll, Indexes.ascending(OWNER_JOB_ID), new IndexOptions().name("idx_bk_owner"));
    createRequiredIndex(
        coll,
        Indexes.ascending(HELD_UNTIL),
        new IndexOptions()
            .name("idx_bk_held_until")
            .partialFilterExpression(new Document(HELD_UNTIL, new Document("$exists", true))));
  }

  private void backfillBusinessKeyReservations() {
    // Existing deployments predate the shared reservation collection. Populate it before this
    // store instance becomes available so every already-active owner participates in the new
    // cross-type uniqueness invariant. Each upsert targets the shared _id and then verifies the
    // stored owner, so concurrent startup is idempotent for the same owner while a conflicting
    // owner fails startup instead of choosing a winner silently.
    removeStaleBusinessKeyReservations();
    for (Document job :
        database
            .getCollection("scheduler_job")
            .find(and(in(STATUS, MongoStoreContext.ACTIVE_STATUSES), ne(BUSINESS_KEY, null)))
            .projection(new Document(ID, 1).append(BUSINESS_KEY, 1))) {
      reserveExisting(
          job.getString(BUSINESS_KEY),
          job.get(ID, UUID.class),
          BusinessKeyReservations.OWNER_TABLE_QUEUE);
    }
    for (Document recurring :
        database
            .getCollection("scheduler_recurring_job")
            .find(ne(BUSINESS_KEY, null))
            .projection(new Document(ID, 1).append(BUSINESS_KEY, 1))) {
      reserveExisting(
          recurring.getString(BUSINESS_KEY),
          recurring.get(ID, UUID.class),
          BusinessKeyReservations.OWNER_TABLE_RECURRING);
    }
  }

  private void removeStaleBusinessKeyReservations() {
    var reservations = database.getCollection("scheduler_business_key_reservation");
    for (Document candidate : reservations.find()) {
      try (ClientSession session = sessions.get()) {
        session.withTransaction(
            () -> {
              // Serialize with every acquire/release of this reservation before checking its owner.
              Document reservation =
                  reservations.findOneAndUpdate(
                      session,
                      eq(ID, candidate.get(ID)),
                      new Document("$inc", new Document("backfill_version", 1L)));
              if (reservation == null || reservation.containsKey(HELD_UNTIL)) return true;
              String key = reservation.getString(ID);
              UUID owner = reservation.get(OWNER_JOB_ID, UUID.class);
              String table = reservation.getString(OWNER_TABLE);
              if (key == null || owner == null || !ownerIsActive(session, key, owner, table))
                reservations.deleteOne(session, eq(ID, reservation.get(ID)));
              return true;
            },
            TRANSACTION_OPTIONS);
      }
    }
  }

  private boolean ownerIsActive(ClientSession session, String key, UUID owner, String table) {
    String collection;
    Bson filter = and(eq(ID, owner), eq(BUSINESS_KEY, key));
    if (BusinessKeyReservations.OWNER_TABLE_QUEUE.equals(table)) {
      collection = "scheduler_job";
      filter = and(filter, in(STATUS, MongoStoreContext.ACTIVE_STATUSES));
    } else if (BusinessKeyReservations.OWNER_TABLE_RECURRING.equals(table)) {
      collection = "scheduler_recurring_job";
    } else return false;
    return database.getCollection(collection).countDocuments(session, filter) > 0;
  }

  void reserveExisting(String businessKey, UUID ownerJobId, String ownerTable) {
    if (businessKey == null || ownerJobId == null) return;
    String collection =
        BusinessKeyReservations.OWNER_TABLE_QUEUE.equals(ownerTable)
            ? "scheduler_job"
            : "scheduler_recurring_job";
    Bson ownerFilter = and(eq(ID, ownerJobId), eq(BUSINESS_KEY, businessKey));
    if (BusinessKeyReservations.OWNER_TABLE_QUEUE.equals(ownerTable))
      ownerFilter = and(ownerFilter, in(STATUS, MongoStoreContext.ACTIVE_STATUSES));
    final Bson eligible = ownerFilter;
    try (ClientSession session = sessions.get()) {
      session.withTransaction(
          () -> {
            // A real owner write (not a snapshot read or no-op update) conflicts with terminal,
            // cancellation and key changes. Revalidate stale cursor candidates inside this
            // transaction.
            long matched =
                database
                    .getCollection(collection)
                    .updateOne(
                        session,
                        eligible,
                        new Document("$inc", new Document("reservation_backfill_version", 1L)))
                    .getMatchedCount();
            if (matched == 0) return true;
            var reservations = database.getCollection("scheduler_business_key_reservation");
            Document reserved = reservations.find(session, eq(ID, businessKey)).first();
            if (reserved == null) {
              reservations.insertOne(
                  session,
                  new Document(ID, businessKey)
                      .append(OWNER_JOB_ID, ownerJobId)
                      .append(OWNER_TABLE, ownerTable)
                      .append(RESERVED_AT, new Date()));
            } else if (!ownerJobId.equals(reserved.get(OWNER_JOB_ID, UUID.class))
                || !ownerTable.equals(reserved.getString(OWNER_TABLE))) {
              throw new IllegalStateException(
                  "Business key is active for multiple MongoDB owners: " + businessKey);
            }
            return true;
          },
          TRANSACTION_OPTIONS);
    }
  }

  private void createJobPropertiesIndexes() {
    var coll = database.getCollection("scheduler_job_properties");
    // Uniqueness mirror of the SQL PK (job_id, property_key); claim-correctness is not at stake
    // but upsert semantics depend on it, so it is required.
    createRequiredIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending("job_id"), Indexes.ascending("property_key")),
        new IndexOptions().name("uk_job_property").unique(true));
    // Cross-job (property_key, value) filter support for the query layer.
    createRequiredIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending("property_key"), Indexes.ascending("value")),
        new IndexOptions().name("idx_property_kv"));
  }

  private void createJobExtensionStateIndexes() {
    var coll = database.getCollection("scheduler_job_extension_state");
    // Uniqueness mirror of the SQL PK (job_id, namespace); initState duplicate detection and the
    // CAS update path both depend on one row per (job, namespace).
    createRequiredIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending("job_id"), Indexes.ascending("namespace")),
        new IndexOptions().name("uk_job_extension_namespace").unique(true));
    // Key-rotation drain check, mirroring idx_job_encryption_key_id on the job table.
    createIndex(coll, Indexes.ascending("encryption_key_id"), "idx_extension_state_key_id");
  }

  private void createJobIndexes() {
    var coll = database.getCollection("scheduler_job");
    createIndex(
        coll,
        Indexes.compoundIndex(
            Indexes.ascending(STATUS),
            Indexes.descending(PRIORITY),
            Indexes.ascending(SCHEDULED_TIME)),
        "idx_job_poll_composite");
    createRequiredIndex(
        coll,
        Indexes.compoundIndex(
            Indexes.ascending(STATUS),
            Indexes.ascending(JOB_TYPE),
            Indexes.descending(PRIORITY),
            Indexes.ascending(SCHEDULED_TIME),
            Indexes.ascending(ID)),
        new IndexOptions().name(MongoIndexHints.JOB_CLAIM_EXEC));
    createRequiredIndex(
        coll,
        Indexes.ascending(IDEMPOTENCY_KEY),
        new IndexOptions().name("idx_job_idempotency_key").unique(true));
    createRequiredIndex(
        coll,
        Indexes.ascending(BUSINESS_KEY),
        new IndexOptions()
            .name("idx_job_active_business_key")
            .unique(true)
            .partialFilterExpression(
                new Document(
                        STATUS,
                        new Document("$in", List.of("PENDING", "RUNNING", "PAUSED", "WAITING")))
                    .append(BUSINESS_KEY, new Document("$type", "string"))));
    createRequiredIndex(
        coll,
        Indexes.ascending(RECURRING_MASTER_ID, STATUS),
        new IndexOptions().name("idx_job_recurring_master_status"));
    createIndex(coll, Indexes.ascending(TAGS), "idx_job_tags");
    createIndex(coll, Indexes.ascending(PICKED_BY), "idx_job_picked_by");
    // Pages batch partial results. Before the batch reducer it had only depends_on.
    createReshapedIndex(coll, Indexes.ascending(DEPENDS_ON, "_id"), "idx_job_depends_on");
    createIndex(coll, Indexes.ascending(TARGET_CLASS), "idx_job_target_class");
    createIndex(coll, Indexes.ascending(METHOD_NAME), "idx_job_method_name");
    createIndex(coll, Indexes.ascending(CREATED_AT), "idx_job_created_at");
    createIndex(coll, Indexes.ascending(UPDATED_AT), "idx_job_updated_at");
    createIndex(coll, Indexes.ascending(TERMINATED_AT), "idx_job_terminated_at");
    createIndex(coll, Indexes.ascending(JOB_TYPE), "idx_job_type");
    createIndex(coll, Indexes.ascending(SUPERSEDED_BY), "idx_job_superseded_by");

    // Dashboard query indexes (query-layer hardening)
    createIndex(coll, Indexes.ascending(TRACE_CONTEXT + ".traceparent"), "idx_job_traceparent");
    createIndex(coll, Indexes.ascending(CALLER_PRINCIPAL, CREATED_AT), "idx_job_principal_created");
    createIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending(STATUS), Indexes.descending(CREATED_AT)),
        "idx_job_status_created");
    // Signal-waiting indexes are claim-correctness-critical: deliverSignalByKey filters on
    // signal_key+status and the timeout scanner filters on status+signal_timeout. Fail startup
    // rather than silently degrade signal delivery to a collection scan.
    createRequiredIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending(SIGNAL_KEY), Indexes.ascending(STATUS)),
        new IndexOptions().name("idx_signal_key_status"));
    createRequiredIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending(STATUS), Indexes.ascending(SIGNAL_TIMEOUT)),
        new IndexOptions().name("idx_signal_timeout_status"));
    createRequiredIndex(
        coll,
        Indexes.ascending(SIGNAL_DELIVERY_ID),
        new IndexOptions().name("idx_signal_delivery_id"));
  }

  private void createRecurringJobIndexes() {
    var coll = database.getCollection("scheduler_recurring_job");
    // Claim path: filter unpaused rows by next_fire. findOneAndUpdate provides single-document
    // atomicity, equivalent to SQL FOR UPDATE SKIP LOCKED on one row at a time.
    createRequiredIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending(IS_PAUSED), Indexes.ascending(NEXT_FIRE)),
        new IndexOptions().name(MongoIndexHints.RECURRING_JOB_CLAIM));
    // Defense in depth within the recurring collection. Cross-type uniqueness is authoritative in
    // scheduler_business_key_reservation; this local guard still rejects duplicate masters if a
    // reservation write is ever bypassed. The partial filter lets anonymous masters coexist.
    createRequiredIndex(
        coll,
        Indexes.ascending(BUSINESS_KEY),
        new IndexOptions()
            .name("uk_rec_business_key")
            .unique(true)
            .partialFilterExpression(new Document(BUSINESS_KEY, new Document("$type", "string"))));
    createIndex(coll, Indexes.ascending(TARGET_CLASS), "idx_rec_target_class");
  }

  private void createRecurringJobArchiveIndexes() {
    var coll = database.getCollection("scheduler_recurring_job_archive");
    createIndex(coll, Indexes.ascending(BUSINESS_KEY), "idx_archive_rec_business_key");
    createIndex(coll, Indexes.ascending(ARCHIVED_AT), "idx_archive_rec_archived_at");
  }

  private void createBatchIndexes() {
    var coll = database.getCollection("scheduler_batch");
    // Backs the recovery scans, which page through the batches with completion_processed=false in
    // _id order. Without _id in the key, a page sorts every open batch or walks every batch ever
    // created. Before 0.7.0 it had only completion_processed.
    createReshapedIndex(
        coll, Indexes.ascending(COMPLETION_PROCESSED, "_id"), "idx_batch_completion_processed");
  }

  private void createBatchMetricsIndexes() {}

  private void createExecutionIndexes() {
    var coll = database.getCollection("scheduler_job_execution");
    createIndex(coll, Indexes.ascending(JOB_ID), "idx_execution_job_id");
    createIndex(
        coll,
        Indexes.ascending(JOB_ID, CLAIM_SEQ),
        new IndexOptions()
            .name("uq_execution_job_claim")
            .unique(true)
            .partialFilterExpression(new Document(CLAIM_SEQ, new Document("$gt", 0))));
    createIndex(
        coll,
        Indexes.ascending(STATUS, CANCEL_ACCEPTED_AT),
        new IndexOptions()
            .name("idx_execution_cancel_accepted")
            .partialFilterExpression(
                new Document(CANCEL_ACCEPTED_AT, new Document("$type", "date"))));
    createIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending(STATUS), Indexes.ascending(STARTED_AT)),
        "idx_execution_status_started");
    createIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending(NODE_ID), Indexes.ascending(STARTED_AT)),
        "idx_execution_node_started");
  }

  private void createLogIndexes() {
    var coll = database.getCollection("scheduler_job_log");
    createIndex(
        coll,
        Indexes.compoundIndex(Indexes.ascending(JOB_ID), Indexes.ascending(TS)),
        "idx_log_job_ts");
    createIndex(coll, Indexes.ascending(TS), "idx_log_ts");
    createIndex(coll, Indexes.ascending("message_key_id"), "idx_joblog_message_key_id");
    createIndex(coll, Indexes.ascending("mdc_key_id"), "idx_joblog_mdc_key_id");
  }

  private void createArchiveIndexes() {
    var coll = database.getCollection("scheduler_job_archive");
    createIndex(coll, Indexes.ascending(ORIGINAL_JOB_ID), "idx_archive_original_job_id");
    createIndex(coll, Indexes.ascending(FINAL_STATUS), "idx_archive_final_status");
    createIndex(coll, Indexes.ascending(ARCHIVED_AT), "idx_archive_archived_at");
    createIndex(coll, Indexes.ascending(TARGET_CLASS), "idx_archive_target_class");
    createIndex(coll, Indexes.ascending(BUSINESS_KEY), "idx_archive_business_key");
    createIndex(coll, Indexes.ascending(ORIGINAL_CREATED_AT), "idx_archive_original_created_at");
    createIndex(coll, Indexes.ascending(COMPLETION_TIME), "idx_archive_completion_time");
    createIndex(coll, Indexes.ascending(JOB_TYPE), "idx_archive_job_type");
    createIndex(coll, Indexes.ascending(PRIORITY), "idx_archive_priority");
  }

  private void createLockIndexes() {
    var coll = database.getCollection("scheduler_lock");
    createIndex(
        coll,
        Indexes.ascending(EXPIRES_AT),
        new IndexOptions().name("idx_lock_ttl").expireAfter(0L, TimeUnit.SECONDS));
  }

  private void createNodeIndexes() {
    var coll = database.getCollection("scheduler_node");
    createIndex(coll, Indexes.ascending(HEARTBEAT_TS), "idx_node_heartbeat");
  }

  private void createWorkflowConditionIndexes() {
    var coll = database.getCollection("scheduler_workflow_condition");
    createIndex(
        coll,
        Indexes.compoundIndex(
            Indexes.ascending(PARENT_JOB_ID), Indexes.ascending(CONDITION_PRIORITY)),
        "idx_wfc_parent_priority");
    createIndex(
        coll,
        Indexes.compoundIndex(
            Indexes.ascending(PARENT_JOB_ID),
            Indexes.ascending(CONDITION_PRIORITY),
            Indexes.ascending(DEFINITION_ORDER)),
        "idx_wfc_evaluation_order");
    createIndex(coll, Indexes.ascending(CHILD_JOB_ID), "idx_wfc_child");
  }

  private void createResourceWaiterIndexes() {
    var coll = database.getCollection("scheduler_resource_waiter");
    createRequiredIndex(
        coll,
        Indexes.compoundIndex(
            Indexes.ascending(RESOURCE_NAME),
            Indexes.descending(PRIORITY),
            Indexes.ascending(WAIT_SINCE, ID)),
        new IndexOptions().name("idx_resource_waiter_order"));
  }

  private void createResourceLimitIndexes() {}

  private void createResourcePermitIndexes() {
    var coll = database.getCollection("scheduler_resource_permit");
    createIndex(coll, Indexes.ascending(RESOURCE_NAME), "idx_permit_resource");
    createIndex(coll, Indexes.ascending(JOB_ID), "idx_permit_job_id");
    createIndex(coll, Indexes.ascending(NODE_ID), "idx_permit_node_id");
  }
}
