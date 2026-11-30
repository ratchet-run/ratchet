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
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import java.util.Arrays;
import java.util.Date;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.bson.Document;
import org.bson.types.ObjectId;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.StoredKeyCheck;

/** Checks stored keys and records successful startup verification in the migration collection. */
public final class MongoStoredKeyCheck {
  private MongoStoredKeyCheck() {}

  private static final String WHITESPACE =
      StoredKeyCheck.whitespace().mapToObj(Character::toString).collect(Collectors.joining());
  private static final Pattern PADDED =
      Pattern.compile("\\A[" + WHITESPACE + "]|[" + WHITESPACE + "]\\z|\\A\\z");

  private static final String CHECK = "strip-stored-keys-v1";

  static void validateOnce(MongoDatabase database) {
    verify(database, true);
  }

  public static void validate(MongoDatabase database) {
    verify(database, false);
  }

  private static void verify(MongoDatabase database, boolean recordCompletion) {
    var primary =
        database.withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.LOCAL);
    ObjectId initialElection = requireWritablePrimary(primary);
    var migrations = primary.getCollection("scheduler_store_migration");
    var marker = Filters.eq("_id", CHECK);
    boolean alreadyVerified = recordCompletion && migrations.find(marker).first() != null;
    if (!alreadyVerified) scan(primary);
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

  private static void scan(MongoDatabase database) {
    var check = new StoredKeyCheck();
    inspect(check, database, "scheduler_node", "_id");
    inspect(check, database, "scheduler_lock", "_id", "owner_node");
    inspect(check, database, "scheduler_job", "execution_target", "picked_by", "signal_key");
    inspect(check, database, "scheduler_recurring_job", "execution_target");
    inspect(check, database, "scheduler_recurring_job_archive", "execution_target");
    inspect(check, database, "scheduler_job_execution", "node_id");
    inspect(check, database, "scheduler_resource_permit", "node_id");
    inspect(check, database, "scheduler_business_key_reservation", "held_by_node");
    inspect(check, database, "scheduler_event_outbox", "node_id");
    check.requireClean();
  }

  private static void inspect(
      StoredKeyCheck check, MongoDatabase db, String collection, String... fields) {
    var filter =
        Filters.or(Arrays.stream(fields).map(field -> Filters.regex(field, PADDED)).toList());
    try (var matches =
        db.getCollection(collection)
            .find(filter)
            .projection(Projections.include(fields))
            .limit(StoredKeyCheck.SAMPLE_LIMIT)
            .iterator()) {
      while (matches.hasNext()) {
        var doc = matches.next();
        for (String field : fields) check.inspect(collection, field, doc.getString(field));
      }
    }
  }

  /** CLI for the stopped database. The URI must name the Ratchet database. */
  public static void main(String[] args) {
    var uri = new ConnectionString(System.getenv("RATCHET_PREFLIGHT_MONGODB_URI"));
    if (uri.getDatabase() == null)
      throw new IllegalArgumentException("MongoDB URI must specify the Ratchet database");
    try (var client = MongoClients.create(uri)) {
      validate(client.getDatabase(uri.getDatabase()));
    }
    System.out.println("Stored keys passed the whitespace check.");
  }
}
