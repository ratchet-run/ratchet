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

import java.sql.SQLException;
import java.util.UUID;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.tck.store.AbstractUnreadableRecurringScheduleContract;

class SqlserverUnreadableRecurringScheduleTest extends AbstractUnreadableRecurringScheduleContract {

  private final SqlserverTestFixture fixture = new SqlserverTestFixture();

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
  protected void overwrite(UUID id, String column, String value) {
    String parameter = column.endsWith("payload") ? "?" : "?";
    try (var connection = fixture.openConnection();
        var update =
            connection.prepareStatement(
                "UPDATE scheduler_recurring_job SET "
                    + column
                    + " = "
                    + parameter
                    + (column.equals("misfire_policy") ? ", max_catch_up_executions = 0" : "")
                    + " WHERE id = ?")) {
      update.setString(1, value);
      update.setBytes(2, UuidByteArrayConverter.toBytes(id));
      if (update.executeUpdate() != 1) throw new AssertionError("No row for " + id);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  protected boolean acceptsNullPayload() {
    return false;
  }

  @Override
  protected void allowAnyEnumName(boolean allowed) {
    try (var connection = fixture.openConnection();
        var statement = connection.createStatement()) {
      for (String sql : allowed ? LOOSEN : RESTORE) {
        statement.execute(sql);
      }
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  private static final String[] LOOSEN = {
    "ALTER TABLE scheduler_recurring_job DROP CONSTRAINT IF EXISTS chk_rec_backoff_policy",
    "ALTER TABLE scheduler_recurring_job DROP CONSTRAINT IF EXISTS chk_rec_misfire_policy"
  };

  private static final String[] RESTORE = {
    "ALTER TABLE scheduler_recurring_job DROP CONSTRAINT IF EXISTS chk_rec_backoff_policy",
    "ALTER TABLE scheduler_recurring_job DROP CONSTRAINT IF EXISTS chk_rec_misfire_policy",
    "ALTER TABLE scheduler_recurring_job ADD CONSTRAINT chk_rec_backoff_policy CHECK ("
        + "backoff_policy IN ('NONE', 'FIXED', 'EXPONENTIAL'))",
    "ALTER TABLE scheduler_recurring_job ADD CONSTRAINT chk_rec_misfire_policy CHECK ("
        + "(misfire_policy = 'CATCH_UP' AND max_catch_up_executions >= 1)"
        + " OR (misfire_policy IN ('SKIP', 'FIRE_ONCE') AND max_catch_up_executions = 0))"
  };
}
