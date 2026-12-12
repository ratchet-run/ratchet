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
import static com.mongodb.client.model.Filters.expr;
import static com.mongodb.client.model.Filters.or;
import static com.mongodb.client.model.Projections.include;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.set;
import static com.mongodb.client.model.Updates.setOnInsert;
import static com.mongodb.client.model.Updates.unset;
import static run.ratchet.store.mongodb.MongoFieldNames.TAGS;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.UpdateOptions;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import org.bson.Document;
import run.ratchet.store.migration.TagMigrationCheck;
import run.ratchet.store.migration.TagStripReport.Owner;

/** Resumable rewrite of live lists after the stopped-store tag preflight. */
final class MongoTagMigration {
  static final String MARKER = "normalize-job-tags-v2";
  static final String ORIGINAL = "ratchet_tag_migration_v2_original";
  static final String ORIGINALS_REMOVED = "originals_removed";
  private static final List<String> COLLECTIONS =
      List.of("scheduler_job", "scheduler_recurring_job");
  private static final Collation EXACT = Collation.builder().locale("simple").build();

  private MongoTagMigration() {}

  static void migrate(MongoDatabase database, Supplier<ClientSession> sessions) {
    var primary = database.withReadPreference(ReadPreference.primary());
    var durable =
        primary.withReadConcern(ReadConcern.MAJORITY).withWriteConcern(WriteConcern.MAJORITY);
    var migrations = durable.getCollection("scheduler_store_migration");
    var marker = eq("_id", MARKER);
    try (var session = sessions.get()) {
      if (!session.isCausallyConsistent()) {
        throw new IllegalStateException(
            "Tag migration requires a causally consistent MongoDB session");
      }
      var state = migrations.find(session, marker).first();
      if (state != null && Boolean.TRUE.equals(state.getBoolean(ORIGINALS_REMOVED))) return;
      if (state == null) {
        try {
          // A majority scan must include the final primary-local writes made before operators
          // stopped
          // the old writers. The reads advance this session to the primary's observed operation
          // time.
          var local = primary.withReadConcern(ReadConcern.LOCAL);
          for (String name : COLLECTIONS) {
            local.getCollection(name).find(session).projection(include("_id")).first();
          }
          TagMigrationCheck.requireSafe(
              (receiver, malformed) ->
                  visit(
                      durable,
                      session,
                      (collection, row) -> receiver.accept(owner(collection, row), original(row))));
          visit(durable, session, (collection, row) -> rewrite(collection, session, row));
          visit(
              durable,
              session,
              (collection, row) -> {
                if (!tags(row, TAGS).equals(TagMigrationCheck.normalize(original(row)))) {
                  throw changed(owner(collection, row));
                }
              });
          migrations.updateOne(
              session,
              marker,
              setOnInsert("completed_at", new Date()),
              new UpdateOptions().upsert(true));
        } catch (RuntimeException failure) {
          // Another initializer may have completed the migration and cleaned the saved arrays
          // during this pass. A transient marker read error must still prevent startup.
          if (migrations.find(session, marker).first() == null) throw failure;
        }
      }
      // Old values must survive until after the marker commits. This lets a later run distinguish
      // an original alias collision from two states of an already validated spelling.
      for (String name : COLLECTIONS) {
        durable.getCollection(name).updateMany(session, exists(ORIGINAL), unset(ORIGINAL));
      }
      migrations.updateOne(session, marker, set(ORIGINALS_REMOVED, true));
    }
  }

  private static void visit(
      MongoDatabase database,
      ClientSession session,
      BiConsumer<MongoCollection<Document>, Document> visitor) {
    for (String name : COLLECTIONS) {
      var collection = database.getCollection(name);
      try (var rows =
          collection
              .find(session, or(exists(TAGS), exists(ORIGINAL)))
              .projection(include(TAGS, ORIGINAL))
              .iterator()) {
        while (rows.hasNext()) visitor.accept(collection, rows.next());
      }
    }
  }

  private static Owner owner(MongoCollection<Document> collection, Document row) {
    boolean master =
        collection.getNamespace().getCollectionName().equals("scheduler_recurring_job");
    return new Owner(master ? "master" : "job", String.valueOf(row.get("_id")), master);
  }

  private static void rewrite(
      MongoCollection<Document> collection, ClientSession session, Document row) {
    var oldTags = original(row);
    var newTags = TagMigrationCheck.normalize(oldTags);
    if (row.containsKey(ORIGINAL)) {
      if (!tags(row, TAGS).equals(newTags)) throw changed(owner(collection, row));
      return;
    }
    if (newTags.equals(oldTags)) return;
    var id = eq("_id", row.get("_id"));
    var exactTags =
        expr(new Document("$eq", List.of("$" + TAGS, new Document("$literal", oldTags))));
    var result =
        collection.updateOne(
            session,
            and(id, exists(ORIGINAL, false), exactTags),
            combine(set(TAGS, newTags), set(ORIGINAL, oldTags)),
            new UpdateOptions().collation(EXACT));
    if (result.getMatchedCount() == 1) return;

    // Another initializer may have performed the same owner rewrite.
    var current =
        collection.find(session, id).collation(EXACT).projection(include(TAGS, ORIGINAL)).first();
    if (current == null
        || !newTags.equals(current.get(TAGS))
        || !oldTags.equals(current.get(ORIGINAL))) {
      throw changed(owner(collection, row));
    }
  }

  private static List<String> original(Document row) {
    return tags(row, row.containsKey(ORIGINAL) ? ORIGINAL : TAGS);
  }

  private static List<String> tags(Document row, String field) {
    if (row.get(field) instanceof List<?> values) {
      var tags = new ArrayList<String>(values.size());
      for (Object value : values) {
        if (!(value instanceof String tag)) throw malformed(row, field);
        tags.add(tag);
      }
      return tags;
    }
    throw malformed(row, field);
  }

  private static IllegalStateException malformed(Document row, String field) {
    return new IllegalStateException(
        "Tag migration blocked for MongoDB document "
            + row.get("_id")
            + ": "
            + field
            + " must be an array of strings. Run the stopped-store tag report.");
  }

  private static IllegalStateException changed(Owner owner) {
    return new IllegalStateException(
        "Tags changed during migration for "
            + owner.kind()
            + " "
            + owner.id()
            + ". Stop Ratchet writers and reconcile the affected memberships before retrying.");
  }
}
