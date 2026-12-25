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
package run.ratchet.store.postgresql;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.hibernate.exception.ConstraintViolationException;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore.SucceededExecution;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractSqlClaimExecutionAuditContract;
import run.ratchet.tck.store.SqlJobLogs;

class PostgresqlJobAuditStoreContractTest extends AbstractSqlClaimExecutionAuditContract {

  private final PostgresqlTestFixture fixture = new PostgresqlTestFixture();

  @Test
  void deleteWaitsForAppend() throws Exception {
    checkLogRace(fixture, "FOR KEY SHARE", true);
  }

  @Test
  void appendSkipsDeletedOwner() throws Exception {
    checkLogRace(fixture, "FOR KEY SHARE", false);
  }

  @Test
  void openAppendAllowsStatusUpdate() throws Exception {
    var audit = auditStore();
    var id = persist(newPendingJob()).getId();
    assertTrue(store().tryPickUpJob(id, "worker"));
    var worker = Executors.newSingleThreadExecutor();
    try {
      fixture.runInTransaction(
          () -> {
            assertEquals(1, audit.appendLogs(List.of(line(id, Instant.now(), "live"))));
            var update =
                worker.submit(
                    () ->
                        store()
                            .compareAndSwapStatus(
                                id, JobStatus.RUNNING, JobStatus.FAILED, "failed"));
            assertTrue(assertDoesNotThrow(() -> update.get(5, TimeUnit.SECONDS)));
          });
    } finally {
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void beginClaimExecutionPropagatesAnUnrelatedUniqueKeyViolation() {
    String owner = "constraint-owner";
    var firstId = store().create(newPendingJob()).getId();
    var secondId = store().create(newPendingJob()).getId();
    assertTrue(store().tryPickUpJob(firstId, owner));
    assertTrue(store().tryPickUpJob(secondId, owner));
    var first = store().findById(firstId).orElseThrow();
    var second = store().findById(secondId).orElseThrow();
    var audit = claimExecutionAuditStore();
    Instant now = Instant.now();
    var failure =
        assertThrows(
            ConstraintViolationException.class,
            () ->
                fixture.runInTransaction(
                    () -> {
                      fixture.executeInCurrentTransaction(
                          "CREATE UNIQUE INDEX execution_audit_test_attempt_key"
                              + " ON scheduler_job_execution(attempt)");
                      assertTrue(
                          audit.beginClaimExecution(
                              UUID.randomUUID(), firstId, first.getClaimSeq(), owner, 1, now));
                      audit.beginClaimExecution(
                          UUID.randomUUID(), secondId, second.getClaimSeq(), owner, 1, now);
                    }));
    assertEquals("execution_audit_test_attempt_key", failure.getConstraintName());
    assertEquals(0, auditStore().countExecutionAttempts(firstId));
    assertEquals(0, auditStore().countExecutionAttempts(secondId));
  }

  @Test
  void rollingBackCancellationAlsoRollsBackExecutionAcceptance() {
    var job = store().create(newPendingJob());
    String nodeId = "rollback-owner";
    assertTrue(store().tryPickUpJob(job.getId(), nodeId));
    var claim = store().findById(job.getId()).orElseThrow();
    UUID execution = UUID.randomUUID();
    Instant start = Instant.now();
    var audit = store().capability(ClaimExecutionAuditStore.class).orElseThrow();
    assertTrue(
        audit.beginClaimExecution(execution, job.getId(), claim.getClaimSeq(), nodeId, 1, start));

    var rollback = new IllegalStateException("rollback cancellation");
    assertSame(
        rollback,
        assertThrows(
            IllegalStateException.class,
            () ->
                fixture.runInTransaction(
                    () -> {
                      assertTrue(store().cancelJob(job.getId()));
                      throw rollback;
                    })));
    assertFalse(audit.finishCanceledExecution(execution, job.getId(), claim.getClaimSeq(), start));
    assertTrue(
        audit.beginClaimExecution(execution, job.getId(), claim.getClaimSeq(), nodeId, 1, start));
  }

  @Test
  void trackedClaimReleaseAndItsAuditRollBackTogether() {
    var job = store().create(newPendingJob());
    String nodeId = "rollback-release-owner";
    assertTrue(store().tryPickUpJob(job.getId(), nodeId));
    var claim = store().findById(job.getId()).orElseThrow();
    UUID execution = UUID.randomUUID();
    Instant start = Instant.now().minusSeconds(5);
    Instant releaseAt = start.plusSeconds(2);
    var audit = claimExecutionAuditStore();
    assertTrue(
        audit.beginClaimExecution(execution, job.getId(), claim.getClaimSeq(), nodeId, 1, start));
    var failure =
        new FailedExecution(
            execution, job.getId(), 1, nodeId, start, releaseAt, "circuit", "open", true);

    var rollback = new IllegalStateException("rollback tracked release");
    assertSame(
        rollback,
        assertThrows(
            IllegalStateException.class,
            () ->
                fixture.runInTransaction(
                    () -> {
                      assertTrue(
                          audit.releaseClaimWithFailedExecution(
                              failure,
                              "open",
                              releaseAt,
                              claim.getAttempts(),
                              claim.getClaimSeq()));
                      throw rollback;
                    })));

    assertEquals(JobStatus.RUNNING, store().getJobStatus(job.getId()));
    assertEquals(
        ExecutionStatus.RUNNING,
        auditStore().findExecutionsByJobId(job.getId(), 1, 0).get(0).getStatus());
    assertTrue(
        audit.releaseClaimWithFailedExecution(
            failure, "open", releaseAt, claim.getAttempts(), claim.getClaimSeq()));
    assertEquals(JobStatus.PENDING, store().getJobStatus(job.getId()));
    assertEquals(
        ExecutionStatus.FAILED,
        auditStore().findExecutionsByJobId(job.getId(), 1, 0).get(0).getStatus());
    assertFalse(
        audit.releaseClaimWithFailedExecution(
            failure, "open", releaseAt, claim.getAttempts(), claim.getClaimSeq()));
    assertEquals(1, auditStore().countExecutionAttempts(job.getId()));
  }

  @Test
  void rejectedContinuationPreservesCallerTransaction() {
    var jobId = store().create(newPendingJob()).getId();
    assertTrue(store().tryPickUpJob(jobId, "continuation-owner"));
    var claim = store().findById(jobId).orElseThrow();
    var now = Instant.now();
    var history = new SucceededExecution(UUID.randomUUID(), jobId, now, 0);
    var marker = newPendingJob();

    fixture.runInTransaction(
        () -> {
          store().create(marker);
          assertFalse(
              claimExecutionAuditStore()
                  .releaseClaimWithSucceededExecution(
                      history, now, claim.getAttempts(), claim.getClaimSeq())
                  .orElseThrow());
        });

    assertTrue(store().findById(marker.getId()).isPresent());
    assertEquals(JobStatus.RUNNING, store().getJobStatus(jobId));
  }

  @Test
  void continuationReleaseAndSuccessfulAuditRollBackTogether() {
    var job = store().create(newPendingJob());
    String owner = "continuation-release-owner";
    assertTrue(store().tryPickUpJob(job.getId(), owner));
    var claim = store().findById(job.getId()).orElseThrow();
    UUID execution = UUID.randomUUID();
    Instant start = Instant.now().minusSeconds(5);
    Instant releaseAt = start.plusSeconds(2);
    var audit = claimExecutionAuditStore();
    assertTrue(
        audit.beginClaimExecution(execution, job.getId(), claim.getClaimSeq(), owner, 1, start));
    var history = new SucceededExecution(execution, job.getId(), releaseAt, 2_000L);

    var rollback = new IllegalStateException("rollback continuation release");
    assertSame(
        rollback,
        assertThrows(
            IllegalStateException.class,
            () ->
                fixture.runInTransaction(
                    () -> {
                      assertEquals(
                          Boolean.TRUE,
                          audit
                              .releaseClaimWithSucceededExecution(
                                  history, releaseAt, claim.getAttempts(), claim.getClaimSeq())
                              .orElseThrow());
                      throw rollback;
                    })));

    assertEquals(JobStatus.RUNNING, store().getJobStatus(job.getId()));
    assertEquals(
        ExecutionStatus.RUNNING,
        auditStore().findExecutionsByJobId(job.getId(), 1, 0).get(0).getStatus());
    assertEquals(
        Boolean.TRUE,
        audit
            .releaseClaimWithSucceededExecution(
                history, releaseAt, claim.getAttempts(), claim.getClaimSeq())
            .orElseThrow());
    assertEquals(JobStatus.PENDING, store().getJobStatus(job.getId()));
    assertTrue(store().cancelJob(job.getId()));
    assertFalse(store().wasCanceledUnderClaim(job.getId(), claim.getClaimSeq()));
    assertEquals(
        Boolean.FALSE,
        audit
            .releaseClaimWithSucceededExecution(
                history, releaseAt, claim.getAttempts(), claim.getClaimSeq())
            .orElseThrow());
    var saved = auditStore().findExecutionsByJobId(job.getId(), 1, 0).get(0);
    assertEquals(execution, saved.getId());
    assertEquals(ExecutionStatus.SUCCEEDED, saved.getStatus());
    assertEquals(2_000L, saved.getDurationMs());
    assertEquals(1, auditStore().countExecutionAttempts(job.getId()));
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

  @Override
  protected RawLog rawLog(UUID id) throws SQLException {
    return SqlJobLogs.read(fixture.openConnection(), id);
  }
}
