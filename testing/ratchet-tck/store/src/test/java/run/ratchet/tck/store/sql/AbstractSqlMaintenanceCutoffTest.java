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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.store.spi.ResourcePermitStore.AcquireResult.ACQUIRED;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.tck.store.JpaContainerFixture;

/** Exclusive Instant cutoffs on the bundled SQL stores' microsecond timestamp columns. */
public abstract class AbstractSqlMaintenanceCutoffTest {

  protected abstract JpaContainerFixture fixture();

  @BeforeEach
  @AfterEach
  void clean() {
    fixture().cleanupStore();
  }

  @ParameterizedTest
  @ValueSource(ints = {-1000, -1, 0, 1, 499, 500, 999, 1000})
  void purgeLogsOlderThanUsesExclusiveCutoff(int offsetNanos) {
    var job = fixture().store().create(fixture().newPendingJob());
    Instant stored = Instant.parse("2024-02-03T04:05:06.999999Z");
    var audit = fixture().auditStore();
    audit.appendLogs(
        List.of(new JobLogEntity(job.getId(), stored, JobLogEntity.LogLevel.INFO, "cutoff")));
    int expected = offsetNanos > 0 ? 1 : 0;
    assertEquals(expected, audit.purgeLogsOlderThan(stored.plusNanos(offsetNanos)));
    assertEquals(1 - expected, audit.purgeLogsOlderThan(stored.plusSeconds(1)));
  }

  @ParameterizedTest
  @ValueSource(ints = {-1000, -1, 0, 1, 499, 500, 999, 1000})
  void missingNodePermitCleanupUsesExclusiveCutoff(int offsetNanos) throws SQLException {
    String resource = "cutoff";
    String missing = "missing-node";
    var permits = fixture().resourcePermitStore();
    permits.configureResource(resource, 1, 1000, null);
    var job = fixture().newPendingJob();
    job.setResourceName(resource);
    var store = fixture().store();
    store.create(job);
    var claimed = store.claimNextBatch(1, missing).get(0);
    assertEquals(
        ACQUIRED,
        permits.tryAcquirePermit(resource, claimed.getId(), claimed.getClaimSeq(), missing));
    assertTrue(store.cancelJob(claimed.getId()));

    Instant stored;
    try (var connection = fixture().openConnection();
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT acquired_at FROM scheduler_resource_permit")) {
      assertTrue(result.next());
      stored = result.getTimestamp(1).toInstant();
      assertFalse(result.next());
    }
    int expected = offsetNanos > 0 ? 1 : 0;
    assertEquals(expected, permits.cleanupPermitsOfMissingNodes(stored.plusNanos(offsetNanos)));
    assertEquals(1 - expected, permits.cleanupPermitsOfMissingNodes(stored.plusSeconds(1)));
  }
}
