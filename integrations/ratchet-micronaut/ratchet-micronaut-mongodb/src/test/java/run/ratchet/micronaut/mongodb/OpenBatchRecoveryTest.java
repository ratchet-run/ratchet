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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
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
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.api.WorkflowCondition.ConditionType;
import run.ratchet.ri.core.BatchService;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.mongodb.MongoJobStore;
import run.ratchet.store.spi.JobStore;

@Testcontainers
class OpenBatchRecoveryTest {
  @Container
  static final MongoDBContainer MONGO =
      new MongoDBContainer("mongo:7")
          .withCreateContainerCmdModifier(
              command ->
                  command
                      .getHostConfig()
                      .withUlimits(List.of(new Ulimit("nofile", 65536L, 65536L))))
          .withReplicaSet()
          .waitingFor(
              Wait.forLogMessage("(?i).*waiting for connections.*", 1)
                  .withStartupTimeout(Duration.ofMinutes(2)));

  private final String database = "recovery_" + UUID.randomUUID().toString().replace("-", "");

  private String mongoUri() {
    String uri = MONGO.getConnectionString();
    int query = uri.indexOf('?');
    String address = query < 0 ? uri : uri.substring(0, query);
    String parameters = query < 0 ? "" : uri.substring(query + 1) + "&";
    // Ratchet validates STANDARD UUID codecs at startup, as it does in the Spring port.
    return address.replaceAll("/+$", "")
        + "/"
        + database
        + "?"
        + parameters
        + "uuidRepresentation=standard";
  }

  private static ApplicationContext start(String node, String uri) {
    Map<String, Object> properties =
        new HashMap<>(
            Map.of(
                "mongodb.uri",
                uri,
                "ratchet.allowed-packages",
                "run.ratchet.micronaut.mongodb",
                "ratchet.schema.auto-migrate",
                true,
                "ratchet.poller.min-delay-ms",
                100,
                "ratchet.poller.max-delay-ms",
                500));

    properties.put("ratchet.node.id", node);
    return ApplicationContext.builder()
        .environments("test", "open-batch")
        .properties(properties)
        .start();
  }

  private MongoCollection<Document> locks(ApplicationContext context) {
    return context.getBean(MongoClient.class).getDatabase(database).getCollection("scheduler_lock");
  }

  @AfterEach
  void dropDatabase() {
    try (MongoClient client = MongoClients.create(MONGO.getConnectionString())) {
      client.getDatabase(database).drop();
    }
  }

  @Test
  void recoveryResumesAfterACrashAtEveryStoreCall() {
    try (var context = start("recovery", mongoUri())) {
      var store = (MongoJobStore) context.getBean(JobStore.class);
      var service = context.getBean(BatchService.class);
      boolean afterClose = false;
      boolean afterCancel = false;
      for (int n = 1; ; n++) {
        var submission = abandonedSubmission(store);
        UUID id = submission.parent();
        boolean crashed = false;
        CrashStore.remaining.set(n);
        try {
          service.recoverStuckBatches();
        } catch (NodeDied death) {
          crashed = true;
        } finally {
          CrashStore.remaining.remove();
        }
        var batch = store.findBatchById(id).orElseThrow();
        if (crashed && batch.getTotalItems() == BatchEntity.ABANDONED_TOTAL_ITEMS) {
          afterClose |= store.getJobStatus(id) == JobStatus.PENDING;
          afterCancel |=
              store.getJobStatus(id) == JobStatus.CANCELED && !batch.getCompletionProcessed();
        }
        locks(context).deleteOne(eq("_id", "batch-submit-" + id));
        service.recoverStuckBatches();
        submission.assertRecovered(store);
        if (!crashed) break;
      }
      assertTrue(afterClose, "no crash between close and parent cancellation");
      assertTrue(afterCancel, "no crash during cancellation");
    }
  }

  private record Submission(
      UUID parent, UUID succeeded, List<UUID> pending, UUID callback, UUID dependant) {
    void assertRecovered(MongoJobStore store) {
      assertEquals(JobStatus.CANCELED, store.getJobStatus(parent));
      for (var id : pending) assertEquals(JobStatus.CANCELED, store.getJobStatus(id));
      assertEquals(JobStatus.SUCCEEDED, store.getJobStatus(succeeded));
      assertEquals(JobStatus.CANCELED, store.getJobStatus(callback));
      assertEquals(JobStatus.CANCELED, store.getJobStatus(dependant));
      var batch = store.findBatchById(parent).orElseThrow();
      assertEquals(1, batch.getCompletedItems());
      assertEquals(pending.size(), batch.getFailedItems());
      assertEquals(BatchEntity.ABANDONED_TOTAL_ITEMS, batch.getTotalItems());
      assertTrue(batch.getCompletionProcessed());
      assertTrue(store.findUnsealedBatchIds(null, 100).isEmpty());
      assertTrue(store.findCancelledOpenBatchIds(null, 100).isEmpty());
    }
  }

  private Submission abandonedSubmission(MongoJobStore store) {
    UUID parent = create(store, JobExecutionType.BATCH_PARENT, null, JobStatus.PENDING);
    var batch = new BatchEntity();
    batch.setId(parent);
    batch.setTotalItems(BatchEntity.OPEN_TOTAL_ITEMS);
    store.saveBatch(batch);
    UUID succeeded = create(store, JobExecutionType.BATCH_CHILD, parent, JobStatus.SUCCEEDED);
    store.incrementCompletedAtomic(parent, 0L);
    List<UUID> pending =
        IntStream.range(0, 3)
            .mapToObj(i -> create(store, JobExecutionType.BATCH_CHILD, parent, JobStatus.PENDING))
            .toList();
    UUID callback = create(store, JobExecutionType.WORKFLOW_BRANCH, parent, JobStatus.PENDING);
    var condition = new WorkflowConditionEntity();
    condition.setParentJobId(parent);
    condition.setChildJobId(callback);
    condition.setConditionType(ConditionType.BATCH_SUCCESS);
    store.saveCondition(condition);
    UUID dependant = create(store, JobExecutionType.CHAIN_STEP, callback, JobStatus.PENDING);
    return new Submission(parent, succeeded, pending, callback, dependant);
  }

  private UUID create(MongoJobStore store, JobExecutionType type, UUID parent, JobStatus status) {
    var job = new JobEntity();
    job.setJobType(type);
    job.setDependsOn(parent);
    job.setStatus(status);
    job.setScheduledTime(Instant.now().plus(Duration.ofDays(30)));
    job.setPayload(JobPayloadFactory.noop());
    job.setIdempotencyKey(UUID.randomUUID().toString());
    return store.create(job).getId();
  }

  @Test
  void eitherNodeRespectsALiveSubmissionUntilTheLeaseExpires() throws Exception {
    try (var first = start("first", mongoUri())) {
      var scheduler = first.getBean(JobSchedulerService.class);
      var store = (MongoJobStore) first.getBean(JobStore.class);
      var ready = new CompletableFuture<UUID>();
      var resume = new CompletableFuture<Void>();
      var executor = Executors.newSingleThreadExecutor();
      try {
        var result =
            executor.submit(
                () ->
                    scheduler
                        .<String>streamingBatch("live")
                        .fromStream(
                            Stream.of("first", "second")
                                .peek(
                                    item -> {
                                      if (item.equals("second"))
                                        resume.orTimeout(60, TimeUnit.SECONDS).join();
                                    }))
                        .withChunkSize(1)
                        .process(OpenBatchJob::process)
                        .onProgress(progress -> ready.complete(progress.batchId()))
                        .start());
        UUID id = ready.get(30, TimeUnit.SECONDS);
        checkLive(first, id);
        recoverOnSecondNode(id);
        assertEquals(JobStatus.CANCELED, store.getJobStatus(id));
        resume.complete(null);
        var failure =
            assertThrows(ExecutionException.class, () -> result.get(30, TimeUnit.SECONDS));
        var cause = assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(cause.getMessage().contains("5 minutes"));
        assertTrue(cause.getMessage().contains("as a new batch"));
        var children = store.findDependants(id, 10, 0);
        assertEquals(1, children.size());
        assertTrue(children.get(0).getStatus().isTerminal());
      } finally {
        resume.complete(null);
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
      }
    }
  }

  private static void checkLive(ApplicationContext context, UUID id) {
    var store = (MongoJobStore) context.getBean(JobStore.class);
    context.getBean(BatchService.class).recoverStuckBatches();
    assertEquals(JobStatus.PENDING, store.getJobStatus(id));
    assertEquals(
        BatchEntity.OPEN_TOTAL_ITEMS, store.findBatchById(id).orElseThrow().getTotalItems());
  }

  // Each runtime needs exclusive ownership of its class loader's converters.
  private void recoverOnSecondNode(UUID id) throws Exception {
    var process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty(
                    "surefire.test.class.path", System.getProperty("java.class.path")),
                SecondNode.class.getName(),
                mongoUri(),
                database,
                id.toString())
            .inheritIO()
            .start();
    try {
      assertTrue(process.waitFor(45, TimeUnit.SECONDS), "second node timed out");
      assertEquals(0, process.exitValue());
    } finally {
      process.destroyForcibly();
    }
  }

  public static final class SecondNode {
    public static void main(String[] args) {
      try (var context = start("second", args[0])) {
        UUID id = UUID.fromString(args[2]);
        checkLive(context, id);
        var locks =
            context.getBean(MongoClient.class).getDatabase(args[1]).getCollection("scheduler_lock");
        assertEquals(1, locks.deleteOne(eq("_id", "batch-submit-" + id)).getDeletedCount());
        context.getBean(BatchService.class).recoverStuckBatches();
        assertEquals(JobStatus.CANCELED, context.getBean(JobStore.class).getJobStatus(id));
      }
    }
  }

  private static final class NodeDied extends Error {}

  @Singleton
  @Requires(env = "open-batch")
  static final class CrashStore implements BeanCreatedEventListener<JobStore> {
    // Background polling must not consume calls from the recovery thread.
    private static final ThreadLocal<Integer> remaining = new ThreadLocal<>();

    @Override
    public JobStore onCreated(BeanCreatedEvent<JobStore> event) {
      JobStore store = event.getBean();
      return (JobStore)
          Proxy.newProxyInstance(
              store.getClass().getClassLoader(),
              new Class<?>[] {MongoJobStore.class},
              (proxy, method, args) -> {
                Integer calls = remaining.get();
                if (calls != null) {
                  if (calls <= 1) throw new NodeDied();
                  remaining.set(calls - 1);
                }
                if (method.getName().equals("capability")) {
                  return ((Class<?>) args[0]).isInstance(proxy)
                      ? Optional.of(proxy)
                      : Optional.empty();
                }
                try {
                  return method.invoke(store, args);
                } catch (InvocationTargetException ex) {
                  throw ex.getCause();
                }
              });
    }
  }
}
