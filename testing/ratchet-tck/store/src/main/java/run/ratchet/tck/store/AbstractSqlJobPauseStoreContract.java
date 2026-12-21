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
package run.ratchet.tck.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;

/**
 * Pause contracts that write the SQL queue row directly. The SQL schemas list the known paused-from
 * statuses in a check rule. A test that stores a status this version does not know drops the rule
 * first, as a migration that adds a status would, and puts it back afterwards.
 */
public abstract class AbstractSqlJobPauseStoreContract extends AbstractJobPauseStoreContract {

  private static final String UNKNOWN_STATUS = "PARKED";

  private static final String DROP_RULE =
      "ALTER TABLE scheduler_job_queue DROP CONSTRAINT chk_queue_paused_from_status";

  private static final String ADD_RULE =
      """
      ALTER TABLE scheduler_job_queue ADD CONSTRAINT chk_queue_paused_from_status
      CHECK (paused_from_status IS NULL OR paused_from_status IN ('PENDING', 'RUNNING', 'PAUSED'))
      """;

  private record QueueRow(String status, String pausedFrom, long version) {}

  protected abstract JpaContainerFixture fixture();

  @Override
  public final JobStore store() {
    return fixture().store();
  }

  @Override
  public final JobEntity newPendingJob() {
    return fixture().newPendingJob();
  }

  @Override
  public final JobEntity newBatchParentJob() {
    return fixture().newBatchParentJob();
  }

  @Override
  public final void cleanupStore() {
    fixture().cleanupStore();
  }

  @Test
  void transitionFromPausedAtomic_unknownPausedFromStatus_throwsAndLeavesJobPaused()
      throws SQLException {
    UUID id = persist(newPendingJob()).getId();
    assertTrue(store().transitionToPaused(id, JobStatus.PENDING));
    try (var connection = fixture().openConnection();
        var sql = connection.createStatement()) {
      sql.execute(DROP_RULE);
      try {
        assertEquals(
            1,
            sql.executeUpdate(
                "UPDATE scheduler_job_queue SET paused_from_status = '"
                    + UNKNOWN_STATUS
                    + "' WHERE status = 'PAUSED'"));
        QueueRow paused = queueRow(sql);
        assertEquals(new QueueRow("PAUSED", UNKNOWN_STATUS, paused.version()), paused);

        var refused =
            assertThrows(IllegalStateException.class, () -> store().transitionFromPausedAtomic(id));
        assertTrue(refused.getMessage().contains(id.toString()), refused.getMessage());
        assertTrue(refused.getMessage().contains(UNKNOWN_STATUS), refused.getMessage());

        assertEquals(paused, queueRow(sql), "A refused resume must leave the queue row unchanged");
        assertEquals(JobStatus.PAUSED, store().getJobStatus(id));
      } finally {
        // The rule checks the rows that exist when it is added, so put a known status back first.
        sql.executeUpdate(
            "UPDATE scheduler_job_queue SET paused_from_status = 'PENDING'"
                + " WHERE paused_from_status = '"
                + UNKNOWN_STATUS
                + "'");
        sql.execute(ADD_RULE);
      }
    }
  }

  /** Reads the only queue row, which belongs to the job that the test paused. */
  private static QueueRow queueRow(Statement sql) throws SQLException {
    try (var rows =
        sql.executeQuery("SELECT status, paused_from_status, version FROM scheduler_job_queue")) {
      assertTrue(rows.next(), "The paused job has no queue row");
      var row = new QueueRow(rows.getString(1), rows.getString(2), rows.getLong(3));
      assertFalse(rows.next(), "The test expects one queue row");
      return row;
    }
  }
}
