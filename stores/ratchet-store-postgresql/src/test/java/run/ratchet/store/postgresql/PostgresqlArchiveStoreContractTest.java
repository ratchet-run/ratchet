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

import static run.ratchet.tck.store.JpaContainerFixture.archiveColumn;
import static run.ratchet.tck.store.JpaContainerFixture.archiveSqlNames;

import java.sql.SQLException;
import java.util.UUID;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractArchiveStoreContract;

class PostgresqlArchiveStoreContractTest extends AbstractArchiveStoreContract {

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

  @Override
  protected void allowUnknownName(ArchiveField field, boolean allowed) {
    try (var connection = fixture.openConnection();
        var statement = connection.createStatement()) {
      statement.execute(
          "ALTER TABLE scheduler_job DROP CONSTRAINT IF EXISTS chk_" + archiveColumn(field));
      if (!allowed) {
        statement.execute(
            """
            ALTER TABLE scheduler_job ADD CONSTRAINT chk_%1$s
            CHECK (%1$s IN (%2$s))
            """
                .formatted(archiveColumn(field), archiveSqlNames(field)));
      }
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
      update.setObject(2, id);
      if (update.executeUpdate() != 1) throw new AssertionError("No row for " + id);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }
}
