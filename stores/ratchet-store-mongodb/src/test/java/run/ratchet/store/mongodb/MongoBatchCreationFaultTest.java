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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Stream;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.WorkflowCondition.ConditionType;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.store.dto.BatchCreation;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.id.UuidV7Factory;

/** The server refuses one write of a new batch after the other, or the reply to its commit. */
@Testcontainers
class MongoBatchCreationFaultTest {

  // Only a server started for tests accepts fail points.
  @Container
  private static final MongoDBContainer MONGO =
      new MongoDBContainer("mongo:7.0")
          .withReplicaSet()
          .withCreateContainerCmdModifier(
              command ->
                  command.withCmd(
                      "--replSet", "docker-rs", "--setParameter", "enableTestCommands=1"));

  private MongoClient client;
  private MongoDatabase database;
  private MongoJobStoreImpl store;

  @BeforeEach
  void open() {
    client = MongoClientFactory.create(MONGO.getConnectionString());
    database = client.getDatabase("faults_" + UUID.randomUUID().toString().substring(0, 8));
    store = new MongoJobStoreImpl(client, database, RatchetOptions.defaults());
    new MongoCollectionInitializer(database, client).initialize();
  }

  @AfterEach
  void close() {
    failPoint("off", new Document());
    database.drop();
    client.close();
  }

  @Test
  void aFailureAtAnyWriteLeavesNothing() {
    Map<String, Long> before = documents();
    BatchCreation creation = newBatch("nightly");
    int writes = 0;
    boolean stored = false;
    while (!stored) {
      failPoint(
          new Document("skip", writes),
          new Document("failCommands", List.of("insert", "update", "delete", "findAndModify"))
              .append("errorCode", 2));
      try {
        stored = store.createBatch(creation);
      } catch (MongoException refused) {
        assertEquals(2, refused.getCode(), refused::toString);
        writes++;
      } finally {
        failPoint("off", new Document());
      }
      if (!stored) {
        assertEquals(before, documents(), "left by a batch whose write " + writes + " failed");
        assertTrue(writes < 100, "the batch is never stored");
      }
    }
    // Keys and jobs of the parent, the two callbacks and the items, two conditions, one record.
    assertTrue(writes >= 11, "writes that failed: " + writes);
    assertStored(creation, "nightly");
  }

  @Test
  void aTransactionThatHasToStartAgainStoresTheBatchOnce() {
    BatchCreation creation = newBatch("nightly");
    failPoint(
        new Document("times", 1),
        new Document("failCommands", List.of("commitTransaction"))
            .append("errorCode", 112)
            .append("errorLabels", List.of("TransientTransactionError")));

    assertTrue(store.createBatch(creation));

    assertStored(creation, "nightly");
    assertEquals(5, database.getCollection("scheduler_job").countDocuments());
  }

  @Test
  void aRepeatedCommitStoresTheBatchOnce() {
    BatchCreation creation = newBatch("nightly");
    // The server commits, but answers like one that shuts down, so the driver sends it again.
    failCommit(
        new Document("code", 91)
            .append("codeName", "ShutdownInProgress")
            .append("errmsg", "Replication is being shut down"));

    assertTrue(store.createBatch(creation));

    assertStored(creation, "nightly");
    assertEquals(5, database.getCollection("scheduler_job").countDocuments());
  }

  @Test
  void aSecondBatchWithTheKeyIsRefusedAfterTheReplyToTheCommitWasLost() {
    BatchCreation creation = newBatch("nightly");
    // The server commits, and the driver gives up on the answer.
    failCommit(
        new Document("code", 50)
            .append("codeName", "MaxTimeMSExpired")
            .append("errmsg", "operation exceeded time limit"));

    assertThrows(RuntimeException.class, () -> store.createBatch(creation));

    assertStored(creation, "nightly");
    Map<String, Long> stored = documents();
    assertThrows(
        DuplicateIdempotencyKeyException.class, () -> store.createBatch(newBatch("nightly")));
    assertEquals(stored, documents());
  }

  private void assertStored(BatchCreation creation, String key) {
    UUID parent = creation.parent().getId();
    assertEquals(Optional.of(parent), store.findOriginalJobIdByIdempotencyKey(key));
    assertEquals(JobStatus.PENDING, store.getJobStatus(parent));
    assertEquals(2, store.findBatchById(parent).orElseThrow().getTotalItems());
    assertEquals(2, store.findConditionsByParentJobId(parent).size());
    assertEquals(
        Stream.concat(creation.callbacks().stream(), creation.children().stream())
            .map(JobEntity::getId)
            .sorted()
            .toList(),
        store.findDependants(parent, 10, 0).stream().map(JobEntity::getId).sorted().toList());
  }

  private Map<String, Long> documents() {
    Map<String, Long> counts = new TreeMap<>();
    for (String name : database.listCollectionNames()) {
      counts.put(name, database.getCollection(name).countDocuments());
    }
    return counts;
  }

  private void failCommit(Document writeConcernError) {
    failPoint(
        new Document("times", 1),
        new Document("failCommands", List.of("commitTransaction"))
            .append("writeConcernError", writeConcernError));
  }

  private void failPoint(Object mode, Document data) {
    client
        .getDatabase("admin")
        .runCommand(
            new Document("configureFailPoint", "failCommand")
                .append("mode", mode)
                .append("data", data));
  }

  private static BatchCreation newBatch(String key) {
    JobEntity parent = newJob(JobExecutionType.BATCH_PARENT, null, key);
    UUID id = parent.getId();
    BatchEntity batch = new BatchEntity();
    batch.setId(id);
    batch.setTotalItems(2);
    List<JobEntity> callbacks =
        Stream.generate(() -> newJob(JobExecutionType.WORKFLOW_BRANCH, id, null)).limit(2).toList();
    List<JobEntity> children =
        Stream.generate(() -> newJob(JobExecutionType.BATCH_CHILD, id, null)).limit(2).toList();
    List<WorkflowConditionEntity> conditions =
        callbacks.stream()
            .map(
                callback -> {
                  WorkflowConditionEntity condition = new WorkflowConditionEntity();
                  condition.setParentJobId(id);
                  condition.setChildJobId(callback.getId());
                  condition.setConditionType(ConditionType.BATCH_SUCCESS);
                  return condition;
                })
            .toList();
    return new BatchCreation(parent, batch, callbacks, conditions, children);
  }

  private static JobEntity newJob(JobExecutionType type, UUID parent, String key) {
    JobEntity job = new JobEntity();
    job.setId(UuidV7Factory.create());
    job.setJobType(type);
    job.setDependsOn(parent);
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(Instant.now());
    job.setPriority(JobPriority.NORMAL);
    job.setBackoffPolicy(BackoffPolicy.NONE);
    job.setIdempotencyKey(key == null ? UUID.randomUUID().toString() : key);
    job.setPayload(new JobPayload("com.example.TestJob", "execute", "()V", false, List.of(), null));
    return job;
  }
}
