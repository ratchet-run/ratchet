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
package run.ratchet.micronaut.mongodb;

import static com.mongodb.client.model.Filters.eq;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.dockerjava.api.model.Ulimit;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.BeanCreatedEvent;
import io.micronaut.context.event.BeanCreatedEventListener;
import jakarta.inject.Singleton;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.core.BatchService;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.mongodb.MongoJobStore;
import run.ratchet.store.spi.JobStore;

/** What is left of a batch on MongoDB when its submission stops before the last write. */
@Testcontainers
class InterruptedBatchSubmissionTest {
  // Only a server started for tests accepts fail points. Every index of every test's database is
  // an open file, and the server stops when it reaches the usual container limit of 1024.
  @Container
  static final MongoDBContainer MONGO =
      new MongoDBContainer("mongo:7")
          .withReplicaSet()
          .withCreateContainerCmdModifier(
              command ->
                  command
                      .withCmd("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1")
                      .getHostConfig()
                      .withUlimits(List.of(new Ulimit("nofile", 65536L, 65536L))));

  private static final String KEY = "nightly-batch";

  private final String database = "interrupted_" + UUID.randomUUID().toString().replace("-", "");
  private ApplicationContext context;
  private JobSchedulerService scheduler;
  private MongoJobStore store;

  @BeforeEach
  void start() {
    String uri = MONGO.getConnectionString();
    int query = uri.indexOf('?');
    String address = (query < 0 ? uri : uri.substring(0, query)).replaceAll("/+$", "");
    String parameters = query < 0 ? "" : uri.substring(query + 1) + "&";
    context =
        ApplicationContext.builder()
            .environments("test", "interrupted-batch")
            .properties(
                Map.of(
                    "mongodb.uri",
                    address + "/" + database + "?" + parameters + "uuidRepresentation=standard",
                    "ratchet.allowed-packages",
                    "run.ratchet.micronaut.mongodb",
                    "ratchet.schema.auto-migrate",
                    true,
                    "ratchet.poller.min-delay-ms",
                    100,
                    "ratchet.poller.max-delay-ms",
                    500))
            .start();
    scheduler = context.getBean(JobSchedulerService.class);
    store = (MongoJobStore) context.getBean(JobStore.class);
  }

  @AfterEach
  void stop() {
    Faults.clear();
    context.close();
    try (MongoClient client = MongoClients.create(MONGO.getConnectionString())) {
      client
          .getDatabase("admin")
          .runCommand(
              new Document("configureFailPoint", "failCommand")
                  .append("mode", "off")
                  .append("data", new Document()));
    }
  }

  @Test
  void aPlainBatchWhoseItemsAreRefusedLeavesNothingAndItsKeyStaysFree() {
    // The job of the batch and its callback are the first two inserts.
    failPoint(
        new Document("skip", 2),
        new Document("failCommands", List.of("insert"))
            .append("namespace", database + ".scheduler_job")
            .append("errorCode", 2));
    assertThrows(RuntimeException.class, () -> submit("plain"));
    failPoint("off", new Document());

    assertNothingIsStored();
    assertTheBatchRuns(submit("plain").id());
  }

  @Test
  void aStreamingBatchWhoseItemsCannotBeStoredIsCanceled() {
    Faults.failOn("bulkInsert", IllegalStateException::new);
    assertThrows(IllegalStateException.class, () -> submit("streaming"));
    assertEquals(JobStatus.CANCELED, store.getJobStatus(parent()), "before any recovery");
    Faults.clear();
    assertNothingIsLeftOpen();
  }

  @ParameterizedTest
  @ValueSource(strings = {"plain", "streaming"})
  void aBatchWhoseNodeDiedBeforeItWasStoredLeavesNothingAndItsKeyStaysFree(String kind) {
    Faults.dieOn("createBatch");
    assertThrows(NodeDied.class, () -> submit(kind));
    Faults.clear();

    assertNothingIsStored();
    assertTheBatchRuns(submit(kind).id());
  }

  @Test
  void aStreamingBatchWhoseNodeDiedBeforeItStoredItemsIsCanceled() {
    Faults.dieOn("bulkInsert");
    assertThrows(NodeDied.class, () -> submit("streaming"));
    Faults.clear();
    assertNothingIsLeftOpen();
  }

  /**
   * The batch is canceled while its submission is frozen, by recovery or by a user. Then the node
   * of the submission dies, so nobody else cancels what it stored.
   */
  @ParameterizedTest
  @ValueSource(strings = {"recovery", "user"})
  void aBatchCanceledDuringItsSubmissionKeepsNoCallbackWhenTheNodeDies(String canceledBy)
      throws Exception {
    var frozen = new CompletableFuture<Void>();
    var resume = new CompletableFuture<Void>();
    var executor = Executors.newSingleThreadExecutor();
    try {
      var result =
          executor.submit(
              () -> {
                Faults.freezeAfterTheBatchIsStored(frozen, resume);
                return submit("streaming");
              });
      frozen.get(30, TimeUnit.SECONDS);
      if (canceledBy.equals("recovery")) {
        recoverAfterTheLeaseRanOut();
      } else {
        assertTrue(scheduler.cancelJob(parent()));
      }
      assertEquals(JobStatus.CANCELED, store.getJobStatus(parent()));
      resume.complete(null);
      var failure = assertThrows(ExecutionException.class, () -> result.get(30, TimeUnit.SECONDS));
      assertEquals(NodeDied.class, failure.getCause().getClass());
    } finally {
      resume.complete(null);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
    }
    assertEquals(1, store.findDependants(parent(), 10, 0).size(), "callbacks");
    assertNothingIsLeftOpen();
  }

  @Test
  void aRetryAfterTheReplyToTheCommitWasLostReturnsTheStoredBatch() {
    submitWithoutAReplyToTheCommit("plain");

    UUID stored = parent();
    assertEquals(stored, submit("plain").id());
    assertTheBatchRuns(stored);
    assertEquals(4, collection("scheduler_job").countDocuments(), "batch, callback and two items");
  }

  @Test
  void aStreamingBatchIsCanceledAfterTheReplyToTheCommitWasLost() {
    submitWithoutAReplyToTheCommit("streaming");

    UUID stored = parent();
    assertEquals(stored, submit("streaming").id());
    assertNothingIsLeftOpen();
  }

  private void submitWithoutAReplyToTheCommit(String kind) {
    // The server commits and then reports this error, which the driver does not retry.
    failPoint(
        "alwaysOn",
        new Document("failCommands", List.of("commitTransaction"))
            .append(
                "writeConcernError",
                new Document("code", 50)
                    .append("codeName", "MaxTimeMSExpired")
                    .append("errmsg", "operation exceeded time limit")));
    assertThrows(RuntimeException.class, () -> submit(kind));
    failPoint("off", new Document());
  }

  /** Versions before 0.7.0 stored the job and the record separately and could die in between. */
  @Test
  void aBatchJobThatAnOldVersionLeftWithoutARecordCanBeCanceled() {
    var leftover = new JobEntity();
    leftover.setJobType(JobExecutionType.BATCH_PARENT);
    leftover.setStatus(JobStatus.PENDING);
    leftover.setScheduledTime(Instant.now());
    leftover.setPayload(JobPayloadFactory.noop());
    leftover.setIdempotencyKey(KEY);
    UUID id = store.create(leftover).getId();

    assertTrue(scheduler.cancelJob(id));

    assertEquals(JobStatus.CANCELED, store.getJobStatus(id));
    assertEquals(id, submit("plain").id(), "a canceled batch keeps its key");
    assertTheBatchRuns(submit("plain", "another-key").id());
  }

  private JobHandle submit(String kind) {
    return submit(kind, KEY);
  }

  private JobHandle submit(String kind, String key) {
    if (kind.equals("plain")) {
      return scheduler
          .enqueueBatch("plain")
          .withIdempotencyKey(key)
          .forEach(List.of("a", "b"), OpenBatchJob::process)
          .thenOnBatchSuccess(MongoTestJob::execute)
          .submit();
    }
    return scheduler
        .<String>streamingBatch("streaming")
        .withIdempotencyKey(key)
        .fromStream(Stream.of("a", "b"))
        .process(OpenBatchJob::process)
        .thenOnBatchSuccess(MongoTestJob::execute)
        .start();
  }

  private UUID parent() {
    return store.findOriginalJobIdByIdempotencyKey(KEY).orElseThrow();
  }

  private MongoCollection<Document> collection(String name) {
    return context.getBean(MongoClient.class).getDatabase(database).getCollection(name);
  }

  private void failPoint(Object mode, Document data) {
    context
        .getBean(MongoClient.class)
        .getDatabase("admin")
        .runCommand(
            new Document("configureFailPoint", "failCommand")
                .append("mode", mode)
                .append("data", data));
  }

  private void recoverAfterTheLeaseRanOut() {
    collection("scheduler_lock").deleteOne(eq("_id", "batch-submit-" + parent()));
    context.getBean(BatchService.class).recoverStuckBatches();
  }

  private void assertNothingIsStored() {
    assertEquals(Optional.empty(), store.findOriginalJobIdByIdempotencyKey(KEY));
    for (String name :
        List.of(
            "scheduler_job",
            "scheduler_batch",
            "scheduler_workflow_condition",
            "scheduler_idempotency_key")) {
      assertEquals(0, collection(name).countDocuments(), name);
    }
  }

  private void assertTheBatchRuns(UUID parent) {
    var deadline = Instant.now().plusSeconds(30);
    while (Instant.now().isBefore(deadline)
        && !(store.getJobStatus(parent).isTerminal() && dependantsEnded(parent))) {
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
    }
    assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(parent), describe(parent));
    var dependants = store.findDependants(parent, 10, 0);
    assertEquals(3, dependants.size(), describe(parent));
    assertTrue(
        dependants.stream().allMatch(job -> job.getStatus() == JobStatus.SUCCEEDED),
        describe(parent));
  }

  private boolean dependantsEnded(UUID parent) {
    return store.findDependants(parent, 10, 0).stream()
        .allMatch(job -> job.getStatus().isTerminal());
  }

  private void assertNothingIsLeftOpen() {
    recoverAfterTheLeaseRanOut();
    assertEquals(JobStatus.CANCELED, store.getJobStatus(parent()), describe(parent()));
    assertTrue(dependantsEnded(parent()), describe(parent()));
  }

  private String describe(UUID parent) {
    return "parent "
        + store.getJobStatus(parent)
        + ", record "
        + store
            .findBatchById(parent)
            .map(b -> b.getCompletedItems() + b.getFailedItems() + "/" + b.getTotalItems())
            .orElse("none")
        + ", dependants "
        + store.findDependants(parent, 10, 0).stream()
            .map(job -> job.getJobType() + " " + job.getStatus())
            .toList();
  }

  private static final class NodeDied extends Error {}

  /** Stops the store calls of one thread, as a failed call or a dead node does. */
  @Singleton
  @Requires(env = "interrupted-batch")
  static final class Faults implements BeanCreatedEventListener<JobStore> {
    private static final ThreadLocal<Faults> CURRENT = new ThreadLocal<>();
    private String method;
    private Supplier<? extends Throwable> failure;
    private CompletableFuture<Void> frozen;
    private CompletableFuture<Void> resume;
    private boolean dead;

    static void failOn(String method, Supplier<RuntimeException> failure) {
      var faults = new Faults();
      faults.method = method;
      faults.failure = failure;
      CURRENT.set(faults);
    }

    static void dieOn(String method) {
      var faults = new Faults();
      faults.method = method;
      CURRENT.set(faults);
    }

    static void freezeAfterTheBatchIsStored(
        CompletableFuture<Void> frozen, CompletableFuture<Void> resume) {
      var faults = new Faults();
      faults.frozen = frozen;
      faults.resume = resume;
      CURRENT.set(faults);
    }

    static void clear() {
      CURRENT.remove();
    }

    private void before(String name) throws Throwable {
      if (dead) throw new NodeDied();
      if (!name.equals(method)) return;
      if (failure != null) throw failure.get();
      dead = true;
      throw new NodeDied();
    }

    private void after(String name) {
      if (frozen == null || !name.equals("createBatch")) return;
      frozen.complete(null);
      resume.orTimeout(60, TimeUnit.SECONDS).join();
      dead = true;
    }

    @Override
    public JobStore onCreated(BeanCreatedEvent<JobStore> event) {
      JobStore store = event.getBean();
      return (JobStore)
          Proxy.newProxyInstance(
              store.getClass().getClassLoader(),
              new Class<?>[] {MongoJobStore.class},
              (proxy, method, args) -> {
                if (method.getName().equals("capability")) {
                  return ((Class<?>) args[0]).isInstance(proxy)
                      ? Optional.of(proxy)
                      : Optional.empty();
                }
                Faults faults = CURRENT.get();
                if (faults != null) faults.before(method.getName());
                try {
                  Object result = method.invoke(store, args);
                  if (faults != null) faults.after(method.getName());
                  return result;
                } catch (InvocationTargetException ex) {
                  throw ex.getCause();
                }
              });
    }
  }
}
