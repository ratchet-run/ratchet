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
import static run.ratchet.tck.store.JpaContainerFixture.archiveColumn;
import static run.ratchet.tck.store.JpaContainerFixture.archiveSqlNames;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractArchiveStoreContract;

class OracleArchiveStoreContractTest extends AbstractArchiveStoreContract {

  private final OracleTestFixture fixture = new OracleTestFixture();
  private boolean loosened;

  @Test
  void archivePreservesFullWidthNodeIdsAndFreeFormActors() {
    for (String actor : List.of("界".repeat(64), "  Operations / shift #2  ")) {
      var id = store().create(newPendingJob()).getId();
      assertTrue(store().compareAndSwapStatus(id, JobStatus.PENDING, JobStatus.RUNNING, null));
      assertTrue(store().markJobFailedTerminal(id, "probe", 1, null));
      archiveStore().archiveAndDeleteJobsBatch(List.of(id), "audit", actor);
      assertEquals(actor, archiveStore().findArchivedJob(id).orElseThrow().getArchivedBy());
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
  protected void allowUnknownName(ArchiveField field, boolean allowed) {
    if (loosened == allowed) return;
    try (var connection = fixture.openConnection();
        var statement = connection.createStatement()) {
      if (allowed) {
        statement.execute("ALTER TABLE scheduler_job DROP CONSTRAINT chk_" + archiveColumn(field));
      } else {
        statement.execute(
            """
            ALTER TABLE scheduler_job ADD CONSTRAINT chk_%1$s
            CHECK (%1$s IN (%2$s))
            """
                .formatted(archiveColumn(field), archiveSqlNames(field)));
      }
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
      update.setBytes(2, UuidRawConverter.toBytes(id));
      if (update.executeUpdate() != 1) throw new AssertionError("No row for " + id);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }
}
