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

import static com.mongodb.client.model.Filters.eq;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import com.mongodb.ReadPreference;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;

/** A real lagging secondary exposes stale reads between the claim write and job retrieval. */
class MongoLaggingSecondaryIT {
  private static final GenericContainer<?> MONGO = new GenericContainer<>("mongo:7.0");
  private static final String STOP = "rsSyncApplyStop";
  private static MongoClient primary;
  private static MongoClient secondary;
  private static MongoClient client;

  @BeforeAll
  static void start() throws Exception {
    int p;
    int s;
    try (var first = new ServerSocket(0);
        var second = new ServerSocket(0)) {
      p = first.getLocalPort();
      s = second.getLocalPort();
    }
    MONGO.setPortBindings(List.of(p + ":" + p, s + ":" + s));
    MONGO
        .withCommand(
            "bash",
            "-ec",
            """
            mkdir -p /data/first /data/second
            args="--replSet rs --bind_ip_all --setParameter enableTestCommands=1"
            mongod $args --port %d --dbpath /data/first --fork --logpath /tmp/first.log
            exec mongod $args --port %d --dbpath /data/second
            """
                .formatted(p, s))
        .waitingFor(
            // Docker opens the host ports before mongod does. Only the second member logs to the
            // console, and it starts once the first accepts connections.
            Wait.forLogMessage("(?i).*waiting for connections.*", 1)
                .withStartupTimeout(Duration.ofMinutes(2)))
        .start();

    String first = "127.0.0.1:" + p;
    String second = "127.0.0.1:" + s;
    primary = MongoClientFactory.create("mongodb://" + first + "/?directConnection=true");
    initiate(first, second);
    secondary =
        MongoClientFactory.create(
            "mongodb://" + second + "/?directConnection=true&readPreference=secondary");
    // secondaryPreferred could fall back to the primary and hide a read that follows the client.
    client =
        MongoClientFactory.create(
            "mongodb://%s,%s/?replicaSet=rs&readPreference=secondary".formatted(first, second));
  }

  private static void initiate(String first, String second) throws InterruptedException {
    var admin = primary.getDatabase("admin");
    var members =
        List.of(
            new Document("_id", 0).append("host", first),
            new Document("_id", 1).append("host", second).append("priority", 0).append("votes", 0));
    admin.runCommand(
        new Document("replSetInitiate", new Document("_id", "rs").append("members", members)));
    await(
        "PRIMARY and SECONDARY",
        () -> {
          var status = admin.runCommand(new Document("replSetGetStatus", 1));
          var nodes = status.getList("members", Document.class);
          return "PRIMARY".equals(nodes.get(0).getString("stateStr"))
              && "SECONDARY".equals(nodes.get(1).getString("stateStr"));
        });
  }

  @AfterAll
  static void stop() {
    try {
      Stream.of(client, secondary, primary).filter(Objects::nonNull).forEach(MongoClient::close);
    } finally {
      MONGO.stop();
    }
  }

  @Test
  void claimReturnsItsJobsWhileASecondaryLags() throws InterruptedException {
    var db = client.getDatabase("ratchet_it");
    var store = new MongoJobStoreImpl(client, db, RatchetOptions.defaults());
    var writer = db.withReadPreference(ReadPreference.primary());
    new MongoCollectionInitializer(writer, client).initialize();

    UUID id = store.save(newPendingJob()).getId();
    var replica = secondary.getDatabase(db.getName());
    await("job on secondary", () -> "PENDING".equals(status(replica, id)));
    assertEquals("PENDING", status(db.withReadPreference(ReadPreference.secondary()), id));

    var admin = secondary.getDatabase("admin");
    var enabled =
        admin.runCommand(new Document("configureFailPoint", STOP).append("mode", "alwaysOn"));
    try {
      admin.runCommand(
          new Document("waitForFailPoint", STOP)
              .append("timesEntered", enabled.get("count", Number.class).longValue() + 1)
              .append("maxTimeMS", 10000));
      var claimed = store.claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-a");
      assertEquals(List.of(id), claimed.stream().map(claim -> claim.id()).toList());
      assertEquals("PENDING", status(replica, id));
      assertEquals("RUNNING", status(writer, id));
    } finally {
      admin.runCommand(new Document("configureFailPoint", STOP).append("mode", "off"));
    }
  }

  private static String status(MongoDatabase db, UUID id) {
    var job = db.getCollection("scheduler_job").find(eq("_id", id)).first();
    return job == null ? null : job.getString("status");
  }

  private static JobEntity newPendingJob() {
    JobEntity job = new JobEntity();
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(Instant.now().minusSeconds(5));
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.NORMAL);
    job.setBackoffPolicy(BackoffPolicy.NONE);
    job.setIdempotencyKey(UUID.randomUUID().toString());
    job.setPayload(new JobPayload("com.example.TestJob", "execute", "()V", false, List.of(), null));
    return job;
  }

  private static void await(String description, BooleanSupplier ready) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
    while (!ready.getAsBoolean()) {
      if (System.nanoTime() >= deadline) {
        fail("Timed out waiting for " + description);
      }
      Thread.sleep(100);
    }
  }
}
