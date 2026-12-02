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

import jakarta.persistence.EntityManager;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;

class SqlserverTerminalTimingTest {
  private final FixedClockFixture fixture = new FixedClockFixture();
  private final JobStore store = fixture.store();

  @AfterEach
  void cleanUp() {
    fixture.cleanupStore();
  }

  @Test
  void cancelCountsElapsedMillisecondsInsteadOfBoundaries() throws SQLException {
    UUID id = runningJob("2020-01-02T03:04:05.000900", null);
    fixture.now = "2020-01-02T03:04:05.0011000";

    assertTrue(store.cancelJob(id));

    assertTiming(id, JobStatus.CANCELED, 900_000, 1_100_000, 0);
  }

  @Test
  void runningCancelUsesRoundedEndAndPickedTimeFallback() throws SQLException {
    UUID id = runningJob(null, "2020-01-02T03:04:05.001000");
    fixture.now = "2020-01-02T03:04:05.0019996";

    assertTrue(store.cancelRunningJob(id, null));

    assertTiming(id, JobStatus.CANCELED, 1_000_000, 2_000_000, 1);
  }

  @Test
  void runningFailureStoresElapsedWholeMilliseconds() throws SQLException {
    UUID id = runningJob("2020-01-02T03:04:05.000900", null);
    fixture.now = "2020-01-02T03:04:05.0041000";

    fail(id, JobStatus.RUNNING);

    assertTiming(id, JobStatus.FAILED, 900_000, 4_100_000, 3);
  }

  @Test
  void missingStartAndPickedTimeUseTheSameRoundedEnd() throws SQLException {
    UUID id = runningJob(null, null);
    fixture.now = "2020-01-02T03:04:05.0019996";

    fail(id, JobStatus.RUNNING);

    assertTiming(id, JobStatus.FAILED, 2_000_000, 2_000_000, 0);
  }

  @Test
  void futureStartClampsNegativeDurationToZero() throws SQLException {
    UUID id = runningJob("2020-01-02T03:04:05.009900", null);
    fixture.now = "2020-01-02T03:04:05.0011000";

    assertTrue(store.cancelJob(id));

    assertTiming(id, JobStatus.CANCELED, 9_900_000, 1_100_000, 0);
  }

  @Test
  void waitingExpiryPreservesExistingTiming() throws SQLException {
    UUID id = runningJob("2020-01-02T03:04:05.000900", null);
    updateTime(
        id,
        "UPDATE scheduler_job SET execution_end_time = CAST(? AS DATETIME2(6)),"
            + " execution_duration_ms = 7 WHERE job_id = ?",
        "2020-01-02T03:04:05.007900");
    store.updateJobStatus(id, JobStatus.WAITING, null);
    fixture.now = "2020-01-02T03:04:05.1111111";

    fail(id, JobStatus.WAITING);

    assertTiming(id, JobStatus.FAILED, 900_000, 7_900_000, 7);
  }

  private void fail(UUID id, JobStatus status) {
    JobEntity job = store.findById(id).orElseThrow();
    boolean waiting = status == JobStatus.WAITING;
    var plan =
        new JobCompletionPlan(
            id,
            status,
            JobStatus.FAILED,
            null,
            null,
            "timeout",
            job.getAttempts() + 1,
            job.getExecutionStartTime(),
            Instant.EPOCH,
            null,
            null,
            null,
            null,
            List.of(),
            waiting ? null : job.getClaimSeq(),
            job.getAttempts(),
            List.of(),
            null,
            waiting ? job.getVersion() : null);
    assertTrue(store.commitCompletion(plan).committed());
  }

  private void assertTiming(
      UUID id, JobStatus status, int startNanos, int endNanos, long expectedDuration) {
    JobEntity terminal = store.findById(id).orElseThrow();
    Instant start = terminal.getExecutionStartTime();
    Instant end = terminal.getExecutionEndTime();
    assertEquals(status, terminal.getStatus());
    assertEquals(startNanos, start.getNano());
    assertEquals(endNanos, end.getNano());
    assertEquals(expectedDuration, Math.max(0L, Duration.between(start, end).toMillis()));
    assertEquals(expectedDuration, terminal.getExecutionDurationMs());
  }

  private UUID runningJob(String start, String picked) throws SQLException {
    UUID id = store.create(fixture.newPendingJob()).getId();
    assertTrue(store.tryPickUpJob(id, "terminal-timing"));
    updateTime(
        id,
        "UPDATE scheduler_job SET execution_start_time = CAST(? AS DATETIME2(6)) WHERE job_id = ?",
        start);
    updateTime(
        id,
        "UPDATE scheduler_job_queue SET picked_at = CAST(? AS DATETIME2(6)) WHERE job_id = ?",
        picked);
    return id;
  }

  private void updateTime(UUID id, String sql, String time) throws SQLException {
    try (var connection = fixture.openConnection();
        var statement = connection.prepareStatement(sql)) {
      statement.setString(1, time);
      statement.setBytes(2, UuidByteArrayConverter.toBytes(id));
      assertEquals(1, statement.executeUpdate());
    }
  }

  private static final class FixedClockFixture extends SqlserverTestFixture {
    private String now;

    @Override
    protected JobStore createStore(EntityManager em, MetricsCollector metrics) {
      EntityManager clocked =
          (EntityManager)
              Proxy.newProxyInstance(
                  EntityManager.class.getClassLoader(),
                  new Class<?>[] {EntityManager.class},
                  (proxy, method, args) -> {
                    // Keep the actual UPDATE and transaction, replacing only its wall-clock input.
                    if (now != null
                        && method.getName().equals("createNativeQuery")
                        && args[0] instanceof String sql
                        && sql.stripLeading().startsWith("UPDATE c")
                        && sql.contains("execution_duration_ms =")) {
                      args[0] =
                          sql.replace("SYSUTCDATETIME()", "CAST('" + now + "' AS DATETIME2(7))");
                    }
                    try {
                      return method.invoke(em, args);
                    } catch (InvocationTargetException e) {
                      throw e.getCause();
                    }
                  });
      return super.createStore(clocked, metrics);
    }
  }
}
