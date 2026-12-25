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
package run.ratchet.store.oracle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractSqlClaimExecutionAuditContract;
import run.ratchet.tck.store.JdbcLockWait;
import run.ratchet.tck.store.SqlJobLogs;

class OracleJobAuditStoreContractTest extends AbstractSqlClaimExecutionAuditContract {

  private static final String SESSION_ID =
      "SELECT TO_NUMBER(SYS_CONTEXT('USERENV', 'SID')) FROM dual";

  private final OracleTestFixture fixture = new OracleTestFixture();

  @Test
  void deleteWaitsForAppend() throws Exception {
    checkLogRace(fixture, "FOR UPDATE", true);
  }

  @Test
  void appendSkipsDeletedOwner() throws Exception {
    checkLogRace(fixture, "FOR UPDATE", false);
  }

  @Test
  void completionHistoryCanCommitWhilePurgeWaitsForItsExecutionRow() throws Exception {
    var store = store();
    var jobId = store.create(newPendingJob()).getId();
    var owner = "purge-race-owner";
    assertTrue(store.tryPickUpJob(jobId, owner));
    var claim = store.findById(jobId).orElseThrow();
    var startedAt = Instant.now().minusSeconds(1);
    assertTrue(
        claimExecutionAuditStore()
            .beginClaimExecution(
                UUID.randomUUID(), jobId, claim.getClaimSeq(), owner, 1, startedAt));
    assertTrue(store.markJobSucceededMinimal(jobId, startedAt, Instant.now(), 1000L, 0L));
    var execution = auditStore().findLatestExecution(jobId).orElseThrow();
    execution.setStatus(ExecutionStatus.SUCCEEDED);
    execution.setEndedAt(Instant.now());

    var purgeSession = new CompletableFuture<Long>();
    var beginPurge = new CountDownLatch(1);
    var worker = Executors.newSingleThreadExecutor();
    try {
      var purge =
          worker.submit(
              () ->
                  fixture.runInTransaction(
                      () -> {
                        String id = HexFormat.of().formatHex(UuidRawConverter.toBytes(jobId));
                        fixture.currentSessionId(
                            "SELECT 1 FROM scheduler_job WHERE job_id = HEXTORAW('"
                                + id
                                + "') FOR UPDATE");
                        purgeSession.complete(fixture.currentSessionId(SESSION_ID));
                        await(beginPurge);
                        assertEquals(1, store.deleteJobsByIds(List.of(jobId)));
                      }));
      long waiter = purgeSession.get(15, TimeUnit.SECONDS);
      var container = fixture.container();
      fixture.runInTransaction(
          () -> {
            long holder = fixture.currentSessionId(SESSION_ID);
            auditStore().saveExecution(execution);
            beginPurge.countDown();
            assertTrue(
                JdbcLockWait.awaitBlockedSession(
                    () ->
                        DriverManager.getConnection(
                            container.getJdbcUrl(), "system", container.getPassword()),
                    "SELECT COUNT(*) FROM v$session WHERE sid = ? AND blocking_session = ?",
                    Duration.ofSeconds(12),
                    waiter,
                    holder),
                "Oracle must observe the purge waiting on the execution history transaction");
          });

      purge.get(15, TimeUnit.SECONDS);
      assertTrue(store.findById(jobId).isEmpty());
      assertEquals(0, auditStore().countExecutionAttempts(jobId));
    } finally {
      beginPurge.countDown();
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(30, TimeUnit.SECONDS), "Timed out coordinating Oracle transactions");
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Oracle transaction interrupted", failure);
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
