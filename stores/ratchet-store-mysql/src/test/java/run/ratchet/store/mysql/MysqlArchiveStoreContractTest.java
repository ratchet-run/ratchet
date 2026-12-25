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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.tck.store.JpaContainerFixture.archiveColumn;
import static run.ratchet.tck.store.JpaContainerFixture.archiveSqlNames;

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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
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
  private boolean loosened;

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

  @Override
  protected void allowUnknownName(ArchiveField field, boolean allowed) {
    if (loosened == allowed) return;
    try (var connection = fixture.openConnection();
        var statement = connection.createStatement()) {
      String extra =
          allowed ? (field == ArchiveField.BACKOFF_POLICY ? ",'FIBONACCI'" : ",'FUTURE'") : "";
      String attributes =
          switch (field) {
            case BACKOFF_POLICY -> "NOT NULL DEFAULT 'NONE'";
            case JOB_TYPE -> "NOT NULL";
            case STATUS -> "NULL";
          };
      statement.execute(
          "ALTER TABLE scheduler_job MODIFY %s ENUM (%s%s) %s"
              .formatted(archiveColumn(field), archiveSqlNames(field), extra, attributes));
      loosened = allowed;
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  protected void overwriteName(UUID id, ArchiveField field, String name) {
    try (var connection = fixture.openConnection();
        var update =
            connection.prepareStatement(
                "UPDATE scheduler_job SET " + archiveColumn(field) + " = ? WHERE job_id = ?")) {
      update.setString(1, name);
      update.setBytes(2, UuidByteArrayConverter.toBytes(id));
      if (update.executeUpdate() != 1) throw new AssertionError("No row for " + id);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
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
                isReadCommitted() ? Optional.of(JobStatus.SUCCEEDED) : Optional.empty();
            for (JobEntity job : batch.jobs()) {
              assertEquals(
                  expectedOrdinaryRead, store().findById(job.getId()).map(JobEntity::getStatus));
            }
            assertEquals(
                2,
                archiveStore()
                    .archiveAndDeleteJobsBatch(
                        batch.jobs().stream().map(JobEntity::getId).toList(), "completed", "tck"));
            moved.set(batch);
          });
    } finally {
      submitter.shutdownNow();
    }

    var batch = moved.get();
    UUID parentId = batch.parent().getId();
    UUID childId = batch.child().getId();
    assertPersistedCounts(List.of(parentId, childId), 0, 1);
    assertArchivedData(parentId, JobExecutionType.BATCH_PARENT, "parent");
    assertArchivedData(childId, JobExecutionType.BATCH_CHILD, "child");
  }

  @ParameterizedTest
  @EnumSource(
      value = JobStatus.class,
      names = {"RUNNING", "FAILED"})
  void committedArchiveMoveCopiesCompletionAfterCallerRead(JobStatus initialStatus)
      throws SQLException {
    UUID jobId = persist(newPendingJob()).getId();
    String owner = "archive-worker";
    var originalClaim = store().claimNextBatch(1, owner).get(0);
    assertEquals(jobId, originalClaim.getId());
    assertTrue(originalClaim.getClaimSeq() > 0);
    if (initialStatus == JobStatus.FAILED) {
      assertTrue(
          store().markJobFailedTerminal(jobId, "first attempt", 1, originalClaim.getClaimSeq()));
    }
    String value = "completed";
    var worker = Executors.newSingleThreadExecutor();
    try {
      fixture.runInTransaction(
          () -> {
            var initial = store().findById(jobId).orElseThrow();
            assertEquals(initialStatus, initial.getStatus());
            if (initialStatus == JobStatus.RUNNING) {
              assertEquals(owner, initial.getPickedBy());
              assertEquals(originalClaim.getClaimSeq(), initial.getClaimSeq());
            } else {
              assertEquals("first attempt", initial.getLastError());
            }

            var terminal =
                CompletableFuture.supplyAsync(
                        () -> {
                          if (initialStatus == JobStatus.FAILED) {
                            assertTrue(store().resetFailedToPending(jobId));
                            var retryClaim =
                                store().claimNextBatch(1, "archive-retry-worker").get(0);
                            assertEquals(jobId, retryClaim.getId());
                            assertTrue(retryClaim.getClaimSeq() > originalClaim.getClaimSeq());
                          }
                          fixture.runInTransaction(() -> completeRunningJob(jobId, value));
                          return readCompletedJob(jobId, value);
                        },
                        worker)
                    .orTimeout(30, TimeUnit.SECONDS)
                    .join();

            var ordinaryRead = store().findById(jobId).orElseThrow();
            assertEquals(
                isReadCommitted() ? JobStatus.SUCCEEDED : initialStatus, ordinaryRead.getStatus());
            assertEquals(
                isReadCommitted() ? terminal.getJobResult() : initial.getJobResult(),
                ordinaryRead.getJobResult());
            assertEquals(
                1,
                archiveStore()
                    .archiveAndDeleteJobsBatch(List.of(terminal.getId()), "completed", "tck"));
          });
    } finally {
      worker.shutdownNow();
    }

    assertPersistedCounts(List.of(jobId), 0, 1);
    assertArchivedData(jobId, JobExecutionType.SINGLE, value);
  }

  private static boolean isReadCommitted() {
    return Integer.getInteger(
            "ratchet.mysql.test.isolation", Connection.TRANSACTION_REPEATABLE_READ)
        == Connection.TRANSACTION_READ_COMMITTED;
  }

  @Test
  void callerRollbackRestoresAValidArchiveMove() throws SQLException {
    var batch = submitAndCompleteBatch();
    var rollback = new IllegalStateException("roll back the caller transaction");
    assertSame(
        rollback,
        assertThrows(
            IllegalStateException.class,
            () ->
                fixture.runInTransaction(
                    () -> {
                      assertEquals(
                          2,
                          archiveStore()
                              .archiveAndDeleteJobsBatch(
                                  batch.jobs().stream().map(JobEntity::getId).toList(),
                                  "completed",
                                  "tck"));
                      for (JobEntity job : batch.jobs()) {
                        assertTrue(store().findById(job.getId()).isEmpty());
                        assertTrue(archiveStore().findArchivedJob(job.getId()).isPresent());
                      }
                      throw rollback;
                    })));

    assertPersistedCounts(batch.jobs().stream().map(JobEntity::getId).toList(), 1, 0);
    assertRestoredData(batch.parent().getId(), JobExecutionType.BATCH_PARENT, "parent");
    assertRestoredData(batch.child().getId(), JobExecutionType.BATCH_CHILD, "child");
  }

  private void assertRestoredData(UUID jobId, JobExecutionType type, String value) {
    var active = store().findById(jobId).orElseThrow();
    assertEquals(type, active.getJobType());
    assertEquals(JobStatus.SUCCEEDED, active.getStatus());
    assertEquals(Json.createValue(value).toString(), active.getJobResult());
    assertEquals(List.of(value), active.getTags());
    assertEquals(value, propertyStore().getProperty(jobId, PROPERTY_KEY).orElseThrow());
    String json = stateStore().getState(jobId, STATE_NAMESPACE).orElseThrow().json();
    try (var reader = Json.createReader(new StringReader(json))) {
      assertEquals(statePayload(value), reader.readObject());
    }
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
          completeRunningJob(jobId, value);
        });
    return readCompletedJob(jobId, value);
  }

  private void completeRunningJob(UUID jobId, String value) {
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
  }

  private JobEntity readCompletedJob(UUID jobId, String value) {
    var terminal = store().findById(jobId).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, terminal.getStatus());
    assertEquals(Json.createValue(value).toString(), terminal.getJobResult());
    return terminal;
  }

  private void assertPersistedCounts(List<UUID> jobIds, int activeCount, int archiveCount)
      throws SQLException {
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
          assertEquals(activeCount, result.getInt(1), "durable active rows for " + jobId);
          assertEquals(archiveCount, result.getInt(2), "durable archive rows for " + jobId);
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
