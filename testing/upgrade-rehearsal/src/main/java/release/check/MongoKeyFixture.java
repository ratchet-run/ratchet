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
package release.check;

import static com.mongodb.client.model.Filters.*;

import com.mongodb.ConnectionString;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Updates;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.Document;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.NoOpMetricsCollector;
import run.ratchet.store.mongodb.MongoClientFactory;
import run.ratchet.store.mongodb.MongoJobStoreFactory;

public class MongoKeyFixture extends KeyFixture {
  public static void main(String[] args) throws Exception {
    String phase = args[0];
    var master = master();
    String uri = System.getenv("SPRING_DATA_MONGODB_URI");
    try (var client = MongoClientFactory.create(uri);
        var session = client.startSession()) {
      var db = client.getDatabase(new ConnectionString(uri).getDatabase());
      if (phase.equals("key-migrate")) {
        MongoJobStoreFactory.create(
            db, client::startSession, RatchetOptions.defaults(), new NoOpMetricsCollector());
      }
      var locks = db.getCollection("scheduler_lock");
      var masters = db.getCollection("scheduler_recurring_job");
      session.withTransaction(
          () -> {
            var doc = masters.find(session, eq("_id", master)).first();
            check(doc != null, "seeded recurring master");
            var tags = gpuTags(doc.getList("tags", String.class, List.of()));
            switch (phase) {
              case "key-seed" -> {
                verifyLocks(locks, session, Map.of());
                check(tags.isEmpty(), "fixture master already has GPU tags");
                for (var lock : BEFORE.entrySet()) {
                  locks.insertOne(
                      session,
                      new Document("_id", lock.getKey())
                          .append("owner_node", lock.getValue())
                          .append("locked_at", new Date())
                          .append(
                              "expires_at",
                              Date.from(
                                  java.time.Instant.now().plus(java.time.Duration.ofDays(30)))));
                }
                masters.updateOne(
                    session,
                    eq("_id", master),
                    Updates.addEachToSet("tags", new ArrayList<>(RAW_TAGS)));
                var seededTags =
                    masters.find(session, eq("_id", master)).first().getList("tags", String.class);
                check(
                    gpuTags(seededTags).size() == 2
                        && Set.copyOf(gpuTags(seededTags)).equals(RAW_TAGS),
                    "distinct raw recurring tags");
                verifyLocks(locks, session, BEFORE);
              }
              case "key-repair" -> {
                verifyLocks(locks, session, BEFORE);
                var previous = locks.find(session, eq("_id", PADDED)).first();
                locks.insertOne(session, new Document(previous).append("_id", RENAMED));
                check(
                    locks.deleteOne(session, eq("_id", PADDED)).getDeletedCount() == 1,
                    "rename exactly one fixture lock");
                verifyLocks(locks, session, AFTER);
                check(
                    tags.size() == 2 && Set.copyOf(tags).equals(RAW_TAGS),
                    "tags unchanged during lock repair");
              }
              case "key-migrate" -> {
                verifyLocks(locks, session, AFTER);
                check(
                    tags.equals(List.of("gpu")), "one canonical recurring tag before registration");
              }
              default -> throw new IllegalArgumentException(phase);
            }
            return null;
          });
    }
    System.out.println("Verified " + phase + " for mongodb");
  }

  static void verifyLocks(
      MongoCollection<Document> locks, ClientSession session, Map<String, String> expected) {
    var found = new HashMap<String, String>();
    for (var doc : locks.find(session, in("_id", CLEAN, PADDED, RENAMED))) {
      found.put(doc.getString("_id"), doc.getString("owner_node"));
    }
    check(found.equals(expected), "unexpected fixture locks or owners");
  }
}
