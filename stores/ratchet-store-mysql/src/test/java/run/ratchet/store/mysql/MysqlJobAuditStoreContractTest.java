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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractSqlClaimExecutionAuditContract;
import run.ratchet.tck.store.SqlJobLogs;

class MysqlJobAuditStoreContractTest extends AbstractSqlClaimExecutionAuditContract {

  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @Test
  void deleteWaitsForAppend() throws Exception {
    checkLogRace(fixture, "LOCK IN SHARE MODE", true);
  }

  @Test
  void appendSkipsDeletedOwner() throws Exception {
    checkLogRace(fixture, "LOCK IN SHARE MODE", false);
  }

  @Test
  void startsOfUnrelatedClaimsDoNotDeadlockOnEmptyExecutionHistory() throws Exception {
    var first = claim("first-worker");
    var second = claim("second-worker");
    var firstExecution = UUID.randomUUID();
    var secondExecution = UUID.randomUUID();
    var startedAt = Instant.now();
    var beforeInserts = new CyclicBarrier(2);
    fixture.observeNativeQueries(
        (sql, event) -> {
          if (!event.completed()
              && event.operation().equals("executeUpdate")
              && sql.startsWith("INSERT INTO scheduler_job_execution")) {
            try {
              beforeInserts.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new AssertionError("Interrupted while waiting for the other claim", e);
            } catch (BrokenBarrierException | TimeoutException e) {
              throw new AssertionError("Both claims must reach their inserts", e);
            }
          }
        });

    var workers = Executors.newFixedThreadPool(2);
    try {
      // Each worker owns its transaction so the fixture cannot retry a deadlock victim.
      var firstStart =
          workers.submit(
              () ->
                  fixture.runInTransaction(
                      () -> assertTrue(begin(first, firstExecution, startedAt))));
      var secondStart =
          workers.submit(
              () ->
                  fixture.runInTransaction(
                      () -> assertTrue(begin(second, secondExecution, startedAt))));
      firstStart.get(15, TimeUnit.SECONDS);
      secondStart.get(15, TimeUnit.SECONDS);
    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
      workers.shutdownNow();
      assertTrue(workers.awaitTermination(30, TimeUnit.SECONDS));
    }

    assertEquals(
        firstExecution, auditStore().findLatestExecution(first.getId()).orElseThrow().getId());
    assertEquals(
        secondExecution, auditStore().findLatestExecution(second.getId()).orElseThrow().getId());
  }

  @Test
  void auditStartsUseCurrentHistoryUnderAnOlderCallerSnapshot() throws InterruptedException {
    var first = claim("first-worker");
    var second = claim("second-worker");
    var original = UUID.randomUUID();
    var startedAt = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    var writer = Executors.newSingleThreadExecutor();
    try {
      fixture.runAtSnapshotIsolation(
          () -> {
            assertTrue(auditStore().findExecutionsByJobId(first.getId(), 10, 0).isEmpty());
            assertTrue(await(writer.submit(() -> begin(first, original, startedAt))));
            assertTrue(auditStore().findExecutionsByJobId(first.getId(), 10, 0).isEmpty());
            assertFalse(begin(first, UUID.randomUUID(), startedAt.plusSeconds(1)));
            assertTrue(begin(first, original, startedAt.plusSeconds(1)));
            assertFalse(begin(second, original, startedAt.plusSeconds(1)));
          });
    } finally {
      writer.shutdownNow();
      assertTrue(writer.awaitTermination(30, TimeUnit.SECONDS));
    }
    var firstHistory = auditStore().findExecutionsByJobId(first.getId(), 10, 0);
    assertEquals(List.of(original), firstHistory.stream().map(e -> e.getId()).toList());
    assertEquals(startedAt, firstHistory.get(0).getStartedAt());
    assertTrue(auditStore().findExecutionsByJobId(second.getId(), 10, 0).isEmpty());
  }

  private JobEntity claim(String owner) {
    var job = store().create(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), owner));
    return store().findById(job.getId()).orElseThrow();
  }

  private boolean begin(JobEntity job, UUID execution, Instant startedAt) {
    return claimExecutionAuditStore()
        .beginClaimExecution(
            execution, job.getId(), job.getClaimSeq(), job.getPickedBy(), 1, startedAt);
  }

  private static boolean await(Future<Boolean> result) {
    try {
      return result.get(15, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted while waiting for execution start", e);
    } catch (ExecutionException | TimeoutException e) {
      throw new AssertionError("Execution start did not complete successfully", e);
    }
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
