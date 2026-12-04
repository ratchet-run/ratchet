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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.store.entity.JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.tck.store.AbstractJobBulkStoreContract;

class PostgresqlJobBulkStoreContractTest extends AbstractJobBulkStoreContract {

  private final PostgresqlTestFixture fixture = new PostgresqlTestFixture();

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

  @ParameterizedTest(name = "heartbeat commits after recovery confirmation: {0}")
  @ValueSource(booleans = {false, true})
  void periodicRecoveryKeepsQueueAndHistoryConsistentWhenHeartbeatCommits(
      boolean afterConfirmation) {
    String owner = "recovering-owner";
    Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    Instant stale = now.minusSeconds(120);
    Instant cutoff = now.minusSeconds(30);
    var jobs = store();
    var audit = jobs.capability(JobAuditStore.class).orElseThrow();
    jobs.upsertHeartbeat(owner, stale);
    var jobId = jobs.create(newPendingJob()).getId();
    assertTrue(jobs.tryPickUpJob(jobId, owner));
    var job = jobs.findById(jobId).orElseThrow();
    job.setPickedAt(stale);
    jobs.save(job);
    var claim = jobs.findById(jobId).orElseThrow();
    var execution = JobExecutionEntity.start(jobId, 1, owner);
    execution.setStartedAt(stale);
    audit.saveExecution(execution);

    var interposed = new AtomicBoolean();
    var heartbeat = Executors.newSingleThreadExecutor();
    OrphanRecovery recovery;
    try {
      fixture.observeNativeQueries(
          (sql, event) -> {
            if (!event.completed()) {
              return;
            }
            String statement = sql.stripLeading().toUpperCase(Locale.ROOT).replaceAll("\\s+", " ");
            boolean interleave =
                afterConfirmation
                    ? event.operation().equals("executeUpdate")
                        && statement.startsWith("UPDATE SCHEDULER_JOB_EXECUTION ")
                        && statement.contains("SET STATUS = 'FAILED'")
                    : event.operation().equals("getResultList")
                        && statement.contains("FROM SCHEDULER_JOB_QUEUE ")
                        && statement.contains("ORDER BY PICKED_AT LIMIT");
            if (interleave && interposed.compareAndSet(false, true)) {
              try {
                // The fixture gives this thread its own transaction and the future waits for
                // commit.
                heartbeat.submit(() -> jobs.upsertHeartbeat(owner, now)).get(10, TimeUnit.SECONDS);
              } catch (Exception failure) {
                throw new AssertionError(
                    "Could not commit heartbeat during orphan recovery", failure);
              }
            }
          });
      recovery = jobs.resetOrphanJobsBefore(cutoff, 3, 1);
    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
      heartbeat.shutdownNow();
    }

    assertTrue(interposed.get());
    assertEquals(now, jobs.findNodeById(owner).orElseThrow().getLastHeartbeat());
    var queue = jobs.findById(jobId).orElseThrow();
    var history = audit.findExecutionsByJobId(jobId, 10, 0);
    assertEquals(1, history.size());
    var storedExecution = history.get(0);
    assertEquals(execution.getId(), storedExecution.getId());
    assertEquals(claim.getClaimSeq(), queue.getClaimSeq());
    assertEquals(claim.getAttempts(), queue.getAttempts());
    if (afterConfirmation) {
      assertEquals(ExecutionStatus.FAILED, storedExecution.getStatus());
      assertEquals(JobStatus.PENDING, queue.getStatus(), "a closed execution must lose its claim");
      assertEquals(new OrphanRecovery(1, 1, 0, List.of()), recovery);
      assertNull(queue.getPickedBy());
      assertNull(queue.getPickedAt());
      assertEquals(claim.getVersion() + 1, queue.getVersion());
      assertNotNull(storedExecution.getEndedAt());
      assertEquals(ORPHAN_RECOVERY_ERROR_MESSAGE, storedExecution.getErrorMessage());
    } else {
      assertEquals(new OrphanRecovery(1, 0, 0, List.of()), recovery);
      assertEquals(JobStatus.RUNNING, queue.getStatus());
      assertEquals(owner, queue.getPickedBy());
      assertEquals(stale, queue.getPickedAt());
      assertEquals(claim.getVersion(), queue.getVersion());
      assertEquals(ExecutionStatus.RUNNING, storedExecution.getStatus());
      assertNull(storedExecution.getEndedAt());
      assertNull(storedExecution.getErrorMessage());
    }
  }
}
