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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Calendar;
import java.util.TimeZone;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobStatus;
import run.ratchet.tck.store.JpaContainerFixture;

/** Verifies archive date bounds against stored SQL timestamps with microsecond precision. */
public abstract class AbstractSqlArchiveCutoffTest {
  private static final Instant STORED = Instant.parse("2020-01-02T03:04:05.999999Z");

  protected abstract JpaContainerFixture fixture();

  @BeforeEach
  @AfterEach
  void cleanup() {
    fixture().cleanupStore();
  }

  @ParameterizedTest
  @ValueSource(ints = {-1000, -499, -1, 0, 1, 499, 500, 999, 1000})
  void archiveDateBoundsCompareTheRequestedInstant(int offsetNanos) throws SQLException {
    var fixture = fixture();
    var jobs = fixture.store();
    var archive = fixture.archiveStore();
    var job = jobs.create(fixture.newPendingJob());
    assertTrue(jobs.compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    assertTrue(
        jobs.markJobSucceeded(job.getId(), null, null, STORED.minusSeconds(1), STORED, 1_000L, 0L));
    storeTimestamp("UPDATE scheduler_job SET terminated_at = ?");
    assertEquals(STORED, readTimestamp("SELECT terminated_at FROM scheduler_job"));
    archive.archiveJob(jobs.findById(job.getId()).orElseThrow(), "date bound", "tck");
    storeTimestamp("UPDATE scheduler_job_archive SET archived_at = ?");
    String archiveTimestamp = "SELECT archived_at FROM scheduler_job_archive";
    assertEquals(STORED, readTimestamp(archiveTimestamp));

    Instant cutoff = STORED.plusNanos(offsetNanos);
    int eligible = archive.findJobsForArchiving(cutoff, 1).size();
    long count = archive.countJobsForArchiving(cutoff);
    int from = archive.findArchivedJobs(null, null, cutoff, null, 1).size();
    int to = archive.findArchivedJobs(null, null, null, cutoff, 1).size();
    int purged = archive.purgeArchivedJobs(cutoff);
    Instant remaining = readTimestamp(archiveTimestamp);

    int strict = offsetNanos > 0 ? 1 : 0;
    assertAll(
        () -> assertEquals(strict, eligible, "eligibility list"),
        () -> assertEquals(strict, count, "eligibility count"),
        () -> assertEquals(offsetNanos <= 0 ? 1 : 0, from, "inclusive lower bound"),
        () -> assertEquals(offsetNanos >= 0 ? 1 : 0, to, "inclusive upper bound"),
        () -> assertEquals(strict, purged, "purge count"),
        () -> assertEquals(strict == 0 ? STORED : null, remaining, "physical archive row"));
  }

  private void storeTimestamp(String sql) throws SQLException {
    try (var conn = fixture().openConnection();
        var query = conn.prepareStatement(sql)) {
      query.setTimestamp(1, Timestamp.from(STORED), utc());
      assertEquals(1, query.executeUpdate());
    }
  }

  private Instant readTimestamp(String sql) throws SQLException {
    try (var conn = fixture().openConnection();
        var query = conn.createStatement();
        var rows = query.executeQuery(sql)) {
      if (!rows.next()) return null;
      Instant stored = rows.getTimestamp(1, utc()).toInstant();
      assertFalse(rows.next());
      return stored;
    }
  }

  private static Calendar utc() {
    return Calendar.getInstance(TimeZone.getTimeZone("UTC"));
  }
}
