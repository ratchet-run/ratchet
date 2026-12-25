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
package run.ratchet.store.sqlserver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.tck.store.AbstractSqlClaimExecutionAuditContract;
import run.ratchet.tck.store.SqlJobLogs;

class SqlserverJobAuditStoreContractTest extends AbstractSqlClaimExecutionAuditContract {

  private final SqlserverTestFixture fixture = new SqlserverTestFixture();

  @Test
  void deleteWaitsForAppend() throws Exception {
    checkLogRace(fixture, "REPEATABLEREAD, ROWLOCK", true);
  }

  @Test
  void appendSkipsDeletedOwner() throws Exception {
    checkLogRace(fixture, "REPEATABLEREAD, ROWLOCK", false);
  }

  @Test
  void startingExecutionDoesNotWaitForAnUnrelatedHistoryRow() throws Exception {
    var store = store();
    var firstJob = store.create(newPendingJob()).getId();
    var secondJob = store.create(newPendingJob()).getId();
    var firstExecution = new UUID(0, 1);
    var secondExecution = UUID.randomUUID();
    var owner = "audit-worker";
    var startedAt = Instant.now();
    assertTrue(store.tryPickUpJob(firstJob, owner));
    assertTrue(store.tryPickUpJob(secondJob, owner));
    var firstClaim = store.findById(firstJob).orElseThrow().getClaimSeq();
    var secondClaim = store.findById(secondJob).orElseThrow().getClaimSeq();
    var audit = claimExecutionAuditStore();
    assertTrue(
        audit.beginClaimExecution(firstExecution, firstJob, firstClaim, owner, 1, startedAt));

    var worker = Executors.newSingleThreadExecutor();
    try (var holder = fixture.openConnection()) {
      holder.setAutoCommit(false);
      try {
        try (var lock =
            holder.prepareStatement(
                "SELECT id FROM scheduler_job_execution WITH (XLOCK, ROWLOCK)"
                    + " WHERE id = CAST(? AS BINARY(16))")) {
          lock.setBytes(1, UuidByteArrayConverter.toBytes(firstExecution));
          try (var result = lock.executeQuery()) {
            assertTrue(result.next());
          }
        }

        var start =
            worker.submit(
                () ->
                    audit.beginClaimExecution(
                        secondExecution, secondJob, secondClaim, owner, 1, startedAt));
        assertTrue(start.get(10, TimeUnit.SECONDS));
      } finally {
        holder.rollback();
      }
    } finally {
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(30, TimeUnit.SECONDS));
    }

    assertEquals(firstExecution, auditStore().findLatestExecution(firstJob).orElseThrow().getId());
    assertEquals(
        secondExecution, auditStore().findLatestExecution(secondJob).orElseThrow().getId());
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
