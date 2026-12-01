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
import static com.mongodb.client.model.Updates.set;

import com.mongodb.ConnectionString;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.bson.Document;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.NoOpMetricsCollector;
import run.ratchet.store.mongodb.MongoClientFactory;
import run.ratchet.store.mongodb.MongoJobStoreFactory;

public class MongoAdditionalFixture extends AdditionalFixture {
  public static void main(String[] args) throws Exception {
    String uri = System.getenv("SPRING_DATA_MONGODB_URI");
    UUID signal = id("signal");
    UUID oneoff = id("oneoff");
    UUID master = id("master");
    try (var client = MongoClientFactory.create(uri);
        var session = client.startSession()) {
      MongoDatabase db = client.getDatabase(new ConnectionString(uri).getDatabase());
      if (args[0].equals("accept-migrated")) {
        MongoJobStoreFactory.create(
            db, client::startSession, RatchetOptions.defaults(), new NoOpMetricsCollector());
      }
      session.withTransaction(
          () -> {
            switch (args[0]) {
              case "accept-inspect" ->
                  inspect(db, session, signal, oneoff, master, RAW_NODE, RAW_SIGNAL, "GPU");
              case "accept-repair" -> {
                inspect(db, session, signal, oneoff, master, RAW_NODE, RAW_SIGNAL, "GPU");
                repair(db, session, signal);
                inspect(db, session, signal, oneoff, master, NODE, SIGNAL, "GPU");
              }
              case "accept-migrated" ->
                  inspect(db, session, signal, oneoff, master, NODE, SIGNAL, "gpu");
              default -> throw new IllegalArgumentException(args[0]);
            }
            return null;
          });
    }
    System.out.println("Verified " + args[0] + " for mongodb");
  }

  private static void inspect(
      MongoDatabase db,
      ClientSession session,
      UUID signal,
      UUID oneoff,
      UUID master,
      String node,
      String signalKey,
      String masterTag) {
    var nodes = db.getCollection("scheduler_node");
    check(
        nodes.countDocuments(session, in("_id", RAW_NODE, NODE)) == 1
            && nodes.find(session, eq("_id", node)).first() != null,
        "one heartbeat with the expected custom provider ID");
    var jobs = db.getCollection("scheduler_job");
    check(
        jobs.countDocuments(
                session,
                and(eq("_id", signal), eq("status", "WAITING"), eq("signal_key", signalKey)))
            == 1,
        "original waiting job and exact signal key");
    check(
        jobs.countDocuments(session, and(eq("_id", oneoff), eq("status", "PENDING"))) == 1,
        "original pending public one-off");
    checkGpuTag(jobs, session, oneoff, "gpu");
    checkGpuTag(db.getCollection("scheduler_recurring_job"), session, master, masterTag);
  }

  private static void checkGpuTag(
      MongoCollection<Document> rows, ClientSession session, UUID id, String expected) {
    var row = rows.find(session, eq("_id", id)).first();
    check(row != null, "original job or master exists: " + id);
    check(
        row.getList("tags", String.class, List.of()).stream()
            .filter("gpu"::equalsIgnoreCase)
            .toList()
            .equals(List.of(expected)),
        "exact stored GPU tag on " + id);
  }

  private static void repair(MongoDatabase db, ClientSession session, UUID signal) {
    var nodes = db.getCollection("scheduler_node");
    var raw = nodes.find(session, eq("_id", RAW_NODE)).first();
    var repaired = new Document(raw).append("_id", NODE);
    nodes.insertOne(session, repaired);
    check(
        nodes.deleteOne(session, eq("_id", RAW_NODE)).getDeletedCount() == 1,
        "renamed one original node");
    check(
        repaired.equals(nodes.find(session, eq("_id", NODE)).first()),
        "preserved node heartbeat and startup metadata");
    for (var field :
        List.of(
            "scheduler_lock.owner_node",
            "scheduler_job.execution_target",
            "scheduler_job.picked_by",
            "scheduler_recurring_job.execution_target",
            "scheduler_recurring_job_archive.execution_target",
            "scheduler_job_execution.node_id",
            "scheduler_resource_permit.node_id",
            "scheduler_business_key_reservation.held_by_node",
            "scheduler_event_outbox.node_id")) {
      int separator = field.indexOf('.');
      String key = field.substring(separator + 1);
      var rows = db.getCollection(field.substring(0, separator));
      var originals =
          rows.find(session, eq(key, RAW_NODE))
              .projection(new Document("_id", 1))
              .map(doc -> doc.get("_id"))
              .into(new ArrayList<>());
      if (!originals.isEmpty()) {
        check(
            rows.updateMany(session, and(in("_id", originals), eq(key, RAW_NODE)), set(key, NODE))
                    .getModifiedCount()
                == originals.size(),
            "updated original node references in " + field);
        check(
            rows.countDocuments(session, and(in("_id", originals), eq(key, NODE)))
                == originals.size(),
            "retained node owners in " + field);
      }
    }
    var jobs = db.getCollection("scheduler_job");
    var previous = jobs.find(session, eq("_id", signal)).first();
    check(
        jobs.updateOne(
                    session,
                    and(eq("_id", signal), eq("status", "WAITING"), eq("signal_key", RAW_SIGNAL)),
                    set("signal_key", SIGNAL))
                .getModifiedCount()
            == 1,
        "exactly one waiting signal repaired");
    check(
        new Document(previous)
            .append("signal_key", SIGNAL)
            .equals(jobs.find(session, eq("_id", signal)).first()),
        "preserved waiting job and all other state");
  }
}
