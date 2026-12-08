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
package run.ratchet.store.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.json.Json;
import jakarta.json.JsonObject;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractArchiveStoreContract;

class MysqlArchiveStoreContractTest extends AbstractArchiveStoreContract {

  private static final String PROPERTY_KEY = "archive.property";
  private static final String STATE_NAMESPACE = "archive-state";

  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @Override
  public JobStore store() {
    return fixture.store();
  }

  @Override
  public JobEntity newPendingJob() {
    return fixture.newPendingJob();
  }

  @Override
  public JobEntity newBatchParentJob() {
    return fixture.newBatchParentJob();
  }

  @Override
  public void cleanupStore() {
    fixture.cleanupStore();
  }

  private record TerminalBatch(JobEntity parent, JobEntity child) {
    List<JobEntity> jobs() {
      return List.of(parent, child);
    }
  }

  @Test
  void committedArchiveMovePreservesBatchCreatedAfterCallerRead() throws SQLException {
    var existingJob = persist(newPendingJob());
    var moved = new AtomicReference<TerminalBatch>();
    var submitter = Executors.newSingleThreadExecutor();
    int isolation =
        Integer.getInteger("ratchet.mysql.test.isolation", Connection.TRANSACTION_REPEATABLE_READ);
    try {
      fixture.runInTransaction(
          () -> {
            // Establish the caller's snapshot before the new batch exists.
            assertEquals(
                JobStatus.PENDING, store().findById(existingJob.getId()).orElseThrow().getStatus());
            TerminalBatch batch =
                CompletableFuture.supplyAsync(this::submitAndCompleteBatch, submitter)
                    .orTimeout(30, TimeUnit.SECONDS)
                    .join();

            Optional<JobStatus> expectedOrdinaryRead =
                isolation == Connection.TRANSACTION_READ_COMMITTED
                    ? Optional.of(JobStatus.SUCCEEDED)
                    : Optional.empty();
            for (JobEntity job : batch.jobs()) {
              assertEquals(
                  expectedOrdinaryRead, store().findById(job.getId()).map(JobEntity::getStatus));
            }
            assertEquals(
                2, archiveStore().archiveAndDeleteJobsBatch(batch.jobs(), "completed", "tck"));
            moved.set(batch);
          });
    } finally {
      submitter.shutdownNow();
    }

    var batch = moved.get();
    UUID parentId = batch.parent().getId();
    UUID childId = batch.child().getId();
    assertCommittedMove(List.of(parentId, childId));
    assertArchivedData(parentId, JobExecutionType.BATCH_PARENT, "parent");
    assertArchivedData(childId, JobExecutionType.BATCH_CHILD, "child");
  }

  private TerminalBatch submitAndCompleteBatch() {
    var parent = persist(newBatchParentJob());
    var child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(parent.getId());
    child = persist(child);

    var terminalChild = completeWithArchiveData(child, "child");
    var terminalParent = completeWithArchiveData(parent, "parent");
    return new TerminalBatch(terminalParent, terminalChild);
  }

  private JobEntity completeWithArchiveData(JobEntity job, String value) {
    UUID jobId = job.getId();
    fixture.runInTransaction(
        () -> {
          assertTrue(
              store().compareAndSwapStatus(jobId, JobStatus.PENDING, JobStatus.RUNNING, null));
          store().insertTags(jobId, List.of(value));
          propertyStore().putProperty(jobId, PROPERTY_KEY, value);
          stateStore().initState(jobId, STATE_NAMESPACE, statePayload(value).toString());
          assertTrue(
              store()
                  .markJobSucceeded(
                      jobId,
                      Json.createValue(value).toString(),
                      String.class.getName(),
                      Instant.EPOCH,
                      Instant.EPOCH.plusSeconds(1),
                      1000L,
                      0L));
        });
    var terminal = store().findById(jobId).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, terminal.getStatus());
    assertEquals(Json.createValue(value).toString(), terminal.getJobResult());
    return terminal;
  }

  private void assertCommittedMove(List<UUID> jobIds) throws SQLException {
    try (var observer = fixture.openConnection();
        var query =
            observer.prepareStatement(
                """
                SELECT (SELECT COUNT(*) FROM scheduler_job WHERE job_id = ?),
                       (SELECT COUNT(*) FROM scheduler_job_archive WHERE original_job_id = ?)
                """)) {
      for (UUID jobId : jobIds) {
        byte[] id = UuidByteArrayConverter.toBytes(jobId);
        query.setBytes(1, id);
        query.setBytes(2, id);
        try (var result = query.executeQuery()) {
          assertTrue(result.next());
          assertEquals(0, result.getInt(1), "the committed move must remove the active job");
          assertEquals(1, result.getInt(2), "the committed move must leave exactly one archive");
        }
      }
    }
  }

  private void assertArchivedData(UUID jobId, JobExecutionType type, String value) {
    var archived = archiveStore().findArchivedJob(jobId).orElseThrow();
    assertEquals(jobId, archived.getOriginalJobId());
    assertEquals(type, archived.getJobType());
    assertEquals(JobStatus.SUCCEEDED, archived.getFinalStatus());
    assertEquals(Json.createValue(value).toString(), archived.getJobResult());
    assertEquals(value, archived.getTags());

    try (var reader = Json.createReader(new StringReader(archived.getProperties()))) {
      assertEquals(
          Json.createObjectBuilder().add(PROPERTY_KEY, value).build(), reader.readObject());
    }
    try (var reader = Json.createReader(new StringReader(archived.getExtensionState()))) {
      var states = reader.readArray();
      assertEquals(1, states.size());
      var state = states.getJsonObject(0);
      assertEquals(STATE_NAMESPACE, state.getString("namespace"));
      try (var payload = Json.createReader(new StringReader(state.getString("state")))) {
        assertEquals(statePayload(value), payload.readObject());
      }
    }
    assertTrue(propertyStore().getProperty(jobId, PROPERTY_KEY).isEmpty());
    assertTrue(stateStore().getState(jobId, STATE_NAMESPACE).isEmpty());
  }

  private static JsonObject statePayload(String value) {
    return Json.createObjectBuilder().add("value", value).build();
  }
}
