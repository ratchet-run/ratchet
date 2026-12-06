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

import com.mongodb.ConnectionString;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.jboss.logging.Logger;
import run.ratchet.api.KeyRule;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.StoredKeyCheck;
import run.ratchet.store.migration.TagStripReport;
import run.ratchet.store.migration.internal.StoredOwnerReport;
import run.ratchet.store.migration.internal.StoredOwnerReport.Field;

/** Checks stored keys and records successful startup verification in the migration collection. */
public final class MongoStoredKeyCheck {
  private static final Logger log = Logger.getLogger(MongoStoredKeyCheck.class);

  private MongoStoredKeyCheck() {}

  private static final String WHITESPACE =
      StoredKeyCheck.whitespace().mapToObj(Character::toString).collect(Collectors.joining());
  private static final Pattern PADDED =
      Pattern.compile("\\A[" + WHITESPACE + "]|[" + WHITESPACE + "]\\z|\\A\\z");

  private static final String CHECK = "strip-stored-keys-v1";
  private static final List<String> TAG_COLLECTIONS =
      List.of("scheduler_job", "scheduler_recurring_job");

  private static final Field NODE = new Field("scheduler_node", "_id", KeyRule.NODE_ID, true, true);
  private static final Field LOCK =
      new Field("scheduler_lock", "_id", KeyRule.LOCK_NAME, true, true);
  private static final Field LOCK_OWNER =
      new Field("scheduler_lock", "owner_node", KeyRule.NODE_ID, false, true);
  private static final Field CLAIM =
      new Field("scheduler_job", "picked_by", KeyRule.NODE_ID, false, false);
  private static final Field EXECUTION =
      new Field("scheduler_job_execution", "node_id", KeyRule.NODE_ID, false, true);
  private static final Field PERMIT =
      new Field("scheduler_resource_permit", "node_id", KeyRule.NODE_ID, false, true);
  private static final Field HOLD =
      new Field(
          "scheduler_business_key_reservation", "held_by_node", KeyRule.NODE_ID, false, false);
  private static final Field OUTBOX =
      new Field("scheduler_event_outbox", "node_id", KeyRule.NODE_ID, false, false);

  private static final List<Field> OWNER_FIELDS =
      List.of(OUTBOX, HOLD, NODE, LOCK, LOCK_OWNER, CLAIM, EXECUTION, PERMIT);
  private static final List<String> OWNER_COLLECTIONS =
      OWNER_FIELDS.stream().map(Field::source).distinct().toList();

  static void validateOnce(MongoDatabase database, Supplier<ClientSession> sessions) {
    verify(database, sessions, true);
  }

  public static void validate(MongoDatabase database, Supplier<ClientSession> sessions) {
    verify(database, sessions, false);
  }

  private static void verify(
      MongoDatabase database, Supplier<ClientSession> sessions, boolean recordCompletion) {
    var primary = database.withReadPreference(ReadPreference.primary());
    ObjectId initialElection = requireWritablePrimary(primary);
    var durable = primary.withReadConcern(ReadConcern.MAJORITY);
    var migrations =
        durable.getCollection("scheduler_store_migration").withWriteConcern(WriteConcern.MAJORITY);
    var marker = Filters.eq("_id", CHECK);
    boolean alreadyVerified = recordCompletion && migrations.find(marker).first() != null;
    if (!alreadyVerified) {
      try (var session = sessions.get()) {
        if (!session.isCausallyConsistent()) {
          throw new SchemaMigrationException(
              "MongoDB stored-key verification requires a causally consistent client session.");
        }
        // A majority snapshot can lag a recent w:1 insert. A local repair can still roll back.
        // Observe every collection on its primary, then require a durable view at or after
        // the operation time observed by the session, including when routing through mongos.
        scan(primary.withReadConcern(ReadConcern.LOCAL), session);
        if (session.getOperationTime() == null) {
          throw new SchemaMigrationException(
              "MongoDB did not return an operation time for stored-key verification.");
        }
        scan(durable, session);
      }
    }
    if (!Objects.equals(initialElection, requireWritablePrimary(primary))) {
      throw new SchemaMigrationException(
          "MongoDB primary changed during stored-key verification. Retry the check.");
    }
    if (recordCompletion && !alreadyVerified) {
      migrations.updateOne(
          marker,
          Updates.setOnInsert("completed_at", new Date()),
          new UpdateOptions().upsert(true));
    }
  }

  private static ObjectId requireWritablePrimary(MongoDatabase primary) {
    // The driver sends primaryPreferred for a direct connection, including to a secondary.
    var hello = primary.runCommand(new Document("hello", 1), ReadPreference.primary());
    if (!Boolean.TRUE.equals(hello.getBoolean("isWritablePrimary"))) {
      throw new SchemaMigrationException(
          "MongoDB stored-key verification requires the replica-set primary or a mongos router.");
    }
    // A mongos has no electionId. Its primary read preference routes finds to shard primaries.
    return hello.getObjectId("electionId");
  }

  private static void scan(MongoDatabase database, ClientSession session) {
    var check = new StoredKeyCheck();
    inspect(check, database, session, NODE.source(), NODE.name());
    inspect(check, database, session, LOCK.source(), LOCK.name(), LOCK_OWNER.name());
    inspect(
        check, database, session, CLAIM.source(), "execution_target", CLAIM.name(), "signal_key");
    inspect(check, database, session, "scheduler_recurring_job", "execution_target");
    inspect(check, database, session, "scheduler_recurring_job_archive", "execution_target");
    inspect(check, database, session, EXECUTION.source(), EXECUTION.name());
    inspect(check, database, session, PERMIT.source(), PERMIT.name());
    inspect(check, database, session, HOLD.source(), HOLD.name());
    inspect(check, database, session, OUTBOX.source(), OUTBOX.name());
    check.requireClean();
  }

  private static void inspect(
      StoredKeyCheck check,
      MongoDatabase db,
      ClientSession session,
      String collection,
      String... fields) {
    var filter =
        Filters.or(Arrays.stream(fields).map(field -> Filters.regex(field, PADDED)).toList());
    try (var matches =
        db.getCollection(collection)
            .find(session, filter)
            .projection(Projections.include(fields))
            .limit(StoredKeyCheck.SAMPLE_LIMIT)
            .iterator()) {
      while (matches.hasNext()) {
        var doc = matches.next();
        for (String field : fields) check.inspect(collection, field, doc.getString(field));
      }
    }
  }

  private static void scanTagOwners(
      MongoDatabase database,
      ClientSession session,
      BiConsumer<TagStripReport.Owner, List<String>> receiver,
      BiConsumer<TagStripReport.Owner, String> malformed) {
    var collections = database.listCollectionNames(session).into(new HashSet<>());
    for (String name : TAG_COLLECTIONS) {
      if (!collections.contains(name))
        throw new IllegalStateException("Missing Ratchet collection " + name);
      boolean recurring = name.equals("scheduler_recurring_job");
      try (var cursor =
          database
              .getCollection(name, BsonDocument.class)
              .find(session, Filters.exists("tags"))
              .projection(new Document("tags", 1))
              .iterator()) {
        while (cursor.hasNext()) {
          var doc = cursor.next();
          String id = new BsonDocument("_id", doc.get("_id")).toJson();
          var owner = new TagStripReport.Owner(recurring ? "master" : "job", id, recurring);
          var value = doc.get("tags");
          if (!value.isArray()) {
            malformed.accept(owner, "tags field is " + value.getBsonType());
            continue;
          }
          var tags = new ArrayList<String>();
          for (var tag : value.asArray()) {
            if (tag.isNull()) tags.add(null);
            else if (tag.isString()) tags.add(tag.asString().getValue());
            else malformed.accept(owner, "tags array contains " + tag.getBsonType());
          }
          receiver.accept(owner, tags);
        }
      }
    }
  }

  static boolean reportTags(
      MongoDatabase database,
      Supplier<ClientSession> sessions,
      String[] args,
      Consumer<String> out) {
    var primary = database.withReadPreference(ReadPreference.primary());
    var election = requireWritablePrimary(primary);
    try (var session = sessions.get()) {
      if (!session.isCausallyConsistent()) {
        throw new IllegalStateException(
            "MongoDB tag preflight requires a causally consistent client session");
      }
      var local = primary.withReadConcern(ReadConcern.LOCAL);
      // A majority read can lag a w:1 write even after the writers have stopped. Read each
      // collection on its primary so the majority scans wait for the observed operation time.
      for (String name : TAG_COLLECTIONS) {
        local.getCollection(name).find(session).projection(Projections.include("_id")).first();
      }
      if (session.getOperationTime() == null)
        throw new IllegalStateException(
            "MongoDB did not return an operation time for tag preflight");

      var durable = primary.withReadConcern(ReadConcern.MAJORITY);
      return TagStripReport.inspect(
          (receiver, malformed) -> {
            scanTagOwners(durable, session, receiver, malformed);
            if (!Objects.equals(election, requireWritablePrimary(primary)))
              throw new IllegalStateException("MongoDB primary changed; rerun tag preflight");
          },
          args,
          out);
    }
  }

  static boolean reportOwners(
      MongoDatabase database, Supplier<ClientSession> sessions, Consumer<String> out) {
    var primary = database.withReadPreference(ReadPreference.primary());
    var election = requireWritablePrimary(primary);
    var report = new StoredOwnerReport();
    try (var session = sessions.get()) {
      if (!session.isCausallyConsistent()) {
        throw new IllegalStateException(
            "MongoDB owner preflight requires a causally consistent client session");
      }
      var local = primary.withReadConcern(ReadConcern.LOCAL);
      requireOwnerCollections(local, session);
      for (String name : OWNER_COLLECTIONS) {
        local.getCollection(name).find(session).projection(Projections.include("_id")).first();
      }
      if (session.getOperationTime() == null) {
        throw new IllegalStateException(
            "MongoDB did not return an operation time for owner preflight");
      }
      var durable = primary.withReadConcern(ReadConcern.MAJORITY);
      requireOwnerCollections(durable, session);
      for (Field field : OWNER_FIELDS) {
        try (var cursor =
            durable
                .getCollection(field.source(), BsonDocument.class)
                .find(session)
                .projection(Projections.include(field.name()))
                .iterator()) {
          while (cursor.hasNext()) {
            var value = cursor.next().get(field.name());
            if (value == null || value.isNull()) {
              report.add(field, null);
            } else if (value.isString()) {
              report.add(field, value.asString().getValue());
            } else {
              throw new IllegalStateException(
                  "Expected a string owner value at "
                      + field.source()
                      + "."
                      + field.name()
                      + ", found "
                      + value.getBsonType());
            }
          }
        }
      }
      if (!Objects.equals(election, requireWritablePrimary(primary))) {
        throw new IllegalStateException("MongoDB primary changed; rerun owner preflight");
      }
    }
    return report.write(out);
  }

  private static void requireOwnerCollections(MongoDatabase database, ClientSession session) {
    var collections = database.listCollectionNames(session).into(new HashSet<>());
    for (String name : OWNER_COLLECTIONS) {
      if (!collections.contains(name)) {
        throw new IllegalStateException(
            "Missing Ratchet collection "
                + name
                + ". Owner reporting requires the complete 0.6.1 or later owner schema.");
      }
    }
  }

  /** CLI for the stopped database. The URI must name the Ratchet database. */
  public static void main(String[] args) {
    var uri = new ConnectionString(System.getenv("RATCHET_PREFLIGHT_MONGODB_URI"));
    if (uri.getDatabase() == null)
      throw new IllegalArgumentException("MongoDB URI must specify the Ratchet database");
    try (var client = MongoClients.create(uri)) {
      var database = client.getDatabase(uri.getDatabase());
      if (args.length == 1 && "--owner-report".equals(args[0])) {
        if (reportOwners(database, client::startSession, StoredOwnerReport.logRecords(log))) {
          throw new IllegalStateException("Owner preflight requires operator review");
        }
        return;
      }
      if (args.length > 0) {
        if (!"--tag-report".equals(args[0]))
          throw new IllegalArgumentException("Expected --tag-report");
        boolean review =
            reportTags(
                database,
                client::startSession,
                Arrays.copyOfRange(args, 1, args.length),
                TagStripReport.logRecords(log));
        if (review) throw new IllegalStateException("Tag preflight requires operator review");
        return;
      }
      validate(database, client::startSession);
    }
    System.out.println("Stored keys passed the whitespace check.");
  }
}
