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

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.github.dockerjava.api.model.Ulimit;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadPreference;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.mongodb.MongoDBContainer;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.JobStoreContractFixture;

/** Shared Testcontainers-based fixture for MongoDB TCK tests. */
public class MongoTestFixture implements JobStoreContractFixture, AutoCloseable {

  // Replica-set mode is required for multi-document transactions (signal delivery, permit
  // acquisition) and retryable writes. 2-minute timeout absorbs RS bootstrap variance on busy
  // hosts; the default 60s would race the "waiting for connections" log line under contention.
  private static final MongoDBContainer MONGO =
      new MongoDBContainer("mongo:7.0")
          // The full contract suite creates many indexed collections in the shared server.
          .withCreateContainerCmdModifier(
              command ->
                  command
                      .getHostConfig()
                      .withUlimits(List.of(new Ulimit("nofile", 65536L, 65536L))))
          .withReplicaSet()
          .waitingFor(
              Wait.forLogMessage("(?i).*waiting for connections.*", 1)
                  .withStartupTimeout(Duration.ofMinutes(2)));

  // One MongoClient is shared across all 22 contract test classes. Each class previously
  // instantiated its own client (default 100-conn pool + its own SDAM monitor thread), which
  // overwhelmed the replica-set primary and caused indefinite server-selection hangs. A bounded
  // serverSelectionTimeout converts any future overload into a fast MongoTimeoutException
  // instead of a 10-minute deadlock.
  private static final ThreadLocal<AtomicInteger> COMMAND_COUNT = new ThreadLocal<>();
  private static final ThreadLocal<Consumer<CommandStartedEvent>> COMMAND_OBSERVER =
      new ThreadLocal<>();

  // The client asks for secondaries, so a store read that keeps the client's preference says so in
  // its command. The test server would still answer it: the driver connects to it directly.
  private static final Queue<String> READS_OFF_PRIMARY = new ConcurrentLinkedQueue<>();

  private static final MongoClient CLIENT;

  private static final AtomicBoolean SHARED_CLOSED = new AtomicBoolean();

  static {
    MONGO.start();
    CLIENT = newClient();
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(MongoTestFixture::closeSharedResources, "ratchet-mongo-test-shutdown"));
  }

  private static MongoClient newClient() {
    MongoClientSettings settings =
        MongoClientSettings.builder()
            .addCommandListener(
                new CommandListener() {
                  @Override
                  public void commandStarted(CommandStartedEvent event) {
                    var preference = event.getCommand().get("$readPreference");
                    // The driver sends primaryPreferred for a primary read on a direct connection.
                    if (preference != null
                        && !preference
                            .asDocument()
                            .getString("mode")
                            .getValue()
                            .startsWith("primary")) {
                      String command = event.getCommandName();
                      READS_OFF_PRIMARY.add(command + " " + event.getCommand().get(command));
                    }
                    var count = COMMAND_COUNT.get();
                    if (count != null) {
                      count.incrementAndGet();
                    }
                    var observer = COMMAND_OBSERVER.get();
                    if (observer != null) observer.accept(event);
                  }
                })
            .applyConnectionString(new ConnectionString(MONGO.getConnectionString()))
            .uuidRepresentation(UuidRepresentation.STANDARD)
            .readPreference(ReadPreference.secondary())
            .applyToClusterSettings(b -> b.serverSelectionTimeout(15, TimeUnit.SECONDS))
            .applyToSocketSettings(b -> b.connectTimeout(10, TimeUnit.SECONDS))
            .build();
    return MongoClients.create(settings);
  }

  private final MongoDatabase database;
  private final MongoJobStore store;
  private final AtomicBoolean closed = new AtomicBoolean();

  public MongoTestFixture() {
    MongoDatabase clientDatabase =
        CLIENT.getDatabase("ratchet_test_" + UUID.randomUUID().toString().substring(0, 8));
    this.store = new MongoJobStoreImpl(CLIENT, clientDatabase, RatchetOptions.defaults());
    this.database = clientDatabase.withReadPreference(ReadPreference.primary());
    // @PostConstruct is CDI-only; instantiation here bypasses it, leaving collections without
    // their unique indexes. Initialize explicitly so contract tests see the same schema as a
    // production deployment.
    new MongoCollectionInitializer(database, CLIENT).initialize();
  }

  MongoArchiveOperations archiveOperations(Clock clock) {
    MongoStoreContext ctx =
        new MongoStoreContext(
            CLIENT, database, RatchetOptions.defaults().store().priorityBoostIntervalMinutes());
    return new MongoArchiveOperations(ctx, clock);
  }

  MongoAuxiliaryOperations auxiliaryOperations(MongoDatabase wrappedDatabase) {
    return new MongoAuxiliaryOperations(new MongoStoreContext(CLIENT, wrappedDatabase));
  }

  MongoDatabase database() {
    return database;
  }

  MongoDatabase adminDatabase() {
    return CLIENT.getDatabase("admin");
  }

  ClientSession startSession() {
    return CLIENT.startSession();
  }

  <T> T observeCommands(Consumer<String> observer, Supplier<T> work) {
    return observeCommandEvents(event -> observer.accept(event.getCommandName()), work);
  }

  <T> T observeCommandEvents(Consumer<CommandStartedEvent> observer, Supplier<T> work) {
    COMMAND_OBSERVER.set(observer);
    try {
      return work.get();
    } finally {
      COMMAND_OBSERVER.remove();
    }
  }

  @Override
  public JobStore store() {
    return store;
  }

  @Override
  public JobEntity newPendingJob() {
    JobEntity job = new JobEntity();
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(Instant.now());
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.NORMAL);
    job.setBackoffPolicy(BackoffPolicy.NONE);
    job.setIdempotencyKey(UUID.randomUUID().toString());
    job.setPayload(new JobPayload("com.example.TestJob", "execute", "()V", false, List.of(), null));
    return job;
  }

  @Override
  public JobEntity newBatchParentJob() {
    JobEntity job = new JobEntity();
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(Instant.now());
    job.setJobType(JobExecutionType.BATCH_PARENT);
    job.setPriority(JobPriority.NORMAL);
    job.setBackoffPolicy(BackoffPolicy.NONE);
    job.setIdempotencyKey(UUID.randomUUID().toString());
    job.setPayload(
        new JobPayload("com.example.BatchJob", "execute", "()V", false, List.of(), null));
    return job;
  }

  // Wipe every collection, including scheduler_resource_waiter, but keep its indexes. Avoids the
  // per-method
  // database.drop() + initialize() cycle, which previously ran ~30 index creates against the
  // replica set for every single test method across 22 contract classes.
  @Override
  public void cleanupStore() {
    for (String name : database.listCollectionNames()) {
      database.getCollection(name).deleteMany(new Document());
    }
    assertReadsAskedForPrimary();
  }

  @Override
  public boolean supportsTransactionalRollback() {
    return false;
  }

  /**
   * MongoJobStore signals stale writes by throwing {@link RatchetOptimisticLockException} directly
   * from {@code save()}. This override lets the TCK stale-write contract recognise the Mongo
   * store's version-mismatch signal without the test itself naming the type.
   */
  @Override
  public boolean isStaleWriteException(Throwable t) {
    return t instanceof RatchetOptimisticLockException;
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    // Drop the per-class database so the shared container does not accumulate state. The
    // shared CLIENT lives for the JVM lifetime; closing it here would break every contract class
    // that runs after this one.
    database.drop();
    assertReadsAskedForPrimary();
  }

  private static void assertReadsAskedForPrimary() {
    List<String> reads = new ArrayList<>();
    for (String read; (read = READS_OFF_PRIMARY.poll()) != null; ) reads.add(read);
    assertEquals(
        List.of(), reads, "store commands since the last check that asked for a secondary");
  }

  private static void closeSharedResources() {
    if (!SHARED_CLOSED.compareAndSet(false, true)) {
      return;
    }
    try {
      CLIENT.close();
    } finally {
      MONGO.close();
    }
  }

  @Override
  public int countStoreStatements(Runnable work) {
    var count = new AtomicInteger();
    COMMAND_COUNT.set(count);
    try {
      work.run();
      return count.get();
    } finally {
      COMMAND_COUNT.remove();
    }
  }
}
