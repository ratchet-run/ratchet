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
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.unset;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractJobBulkStoreContract;

/** MongoDB contract test for {@code JobBulkStore} operations. */
class MongoJobBulkStoreContractTest extends AbstractJobBulkStoreContract {

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @AfterAll
  static void closeFixture() {
    fixture.close();
  }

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

  @Test
  void closeStaleExecutions_pagesPastProtectedChunk() {
    Instant now = Instant.now();
    JobEntity running = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(running.getId(), "live"));
    List<Document> protectedRows = new ArrayList<>();
    for (int i = 0; i < MongoJobCrudOperations.ORPHAN_EXECUTION_CLOSE_BATCH; i++) {
      protectedRows.add(
          new Document("_id", UUID.randomUUID())
              .append("job_id", running.getId())
              .append("status", "RUNNING")
              .append("started_at", Date.from(now.minusSeconds(10800))));
    }
    var executions = fixture.database().getCollection("scheduler_job_execution");
    executions.insertMany(protectedRows);
    JobEntity pending = persist(newPendingJob());
    var row = JobExecutionEntity.start(pending.getId(), 1, "node");
    row.setStartedAt(now.minusSeconds(7200));
    auditStore().saveExecution(row);
    assertEquals(1, store().closeStaleExecutions(now.plusSeconds(600), 1));
    assertEquals(500, executions.countDocuments(eq("status", "RUNNING")));
    assertEquals(
        ExecutionStatus.FAILED,
        auditStore().findExecutionsByJobId(pending.getId(), 100, 0).get(0).getStatus());
  }

  @Test
  void closeStaleExecutions_closesRowsOfDeletedJobs() {
    Instant now = Instant.now();
    JobEntity job = persist(newPendingJob());
    var row = JobExecutionEntity.start(job.getId(), 1, "node");
    row.setStartedAt(now.minusSeconds(7200));
    auditStore().saveExecution(row);
    store().deleteJobsByIds(List.of(job.getId()));
    assertEquals(1, store().closeStaleExecutions(now.plusSeconds(600), 1));
    var closed = auditStore().findExecutionsByJobId(job.getId(), 100, 0).get(0);
    assertEquals(ExecutionStatus.FAILED, closed.getStatus());
    assertEquals(JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE, closed.getErrorMessage());
  }

  @Test
  void exhaustedLegacyOrphanFailsExactlyOnceAndReleasesItsBusinessKey() {
    JobEntity pending = newPendingJob();
    pending.setBusinessKey("legacy-business-key");
    JobEntity job = persist(pending);
    assertTrue(store().tryPickUpJob(job.getId(), "dead"));
    // Neither field existed on a 0.5.0 RUNNING document.
    fixture
        .database()
        .getCollection("scheduler_job")
        .updateOne(eq("_id", job.getId()), combine(unset("claim_seq"), unset("crash_count")));

    Instant cutoff = Instant.now().plusSeconds(60);
    var recovery = store().resetOrphanJobsBefore(cutoff, 0, 500);
    assertEquals(0, recovery.reset());
    assertEquals(1, recovery.exhausted().size());
    var orphan = recovery.exhausted().get(0);
    assertEquals(0, orphan.crashCount());
    assertEquals(0L, orphan.claimSeq());
    var failure =
        new JobCompletionPlan(
            job.getId(),
            JobStatus.RUNNING,
            JobStatus.FAILED,
            null,
            null,
            "crash budget exhausted",
            0,
            null,
            null,
            null,
            null,
            null,
            null,
            List.of(),
            orphan.claimSeq(),
            null,
            List.of(),
            null,
            null);
    assertTrue(store().commitCompletion(failure).committed());
    assertFalse(store().commitCompletion(failure).committed());
    assertEquals(JobStatus.FAILED, store().findById(job.getId()).orElseThrow().getStatus());
    assertTrue(store().findBusinessKeyHolder(pending.getBusinessKey()).isEmpty());
    assertTrue(store().resetOrphanJobsBefore(cutoff, 0, 500).exhausted().isEmpty());
  }

  @Test
  void savePreservesStoreOwnedCrashBudget() {
    JobEntity job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "dead"));
    assertEquals(1, store().resetOrphanJobsForNode("dead", 3, 500).reset());
    JobEntity pending = store().findById(job.getId()).orElseThrow();
    store().save(pending);

    Document stored =
        fixture.database().getCollection("scheduler_job").find(eq("_id", job.getId())).first();
    assertEquals(1, stored.getInteger("crash_count"));
  }
}
