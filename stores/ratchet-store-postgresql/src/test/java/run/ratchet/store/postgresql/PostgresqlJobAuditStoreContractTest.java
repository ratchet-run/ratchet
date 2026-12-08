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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractSqlClaimExecutionAuditContract;

class PostgresqlJobAuditStoreContractTest extends AbstractSqlClaimExecutionAuditContract {

  private final PostgresqlTestFixture fixture = new PostgresqlTestFixture();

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
}
