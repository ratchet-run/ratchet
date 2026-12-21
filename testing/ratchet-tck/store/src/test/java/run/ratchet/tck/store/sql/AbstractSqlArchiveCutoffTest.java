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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Calendar;
import java.util.List;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrator;
import run.ratchet.tck.store.JpaContainerFixture;

/** Verifies archive date bounds against stored SQL timestamps with microsecond precision. */
public abstract class AbstractSqlArchiveCutoffTest {
  private static final Instant STORED = Instant.parse("2020-01-02T03:04:05.999999Z");

  protected abstract JpaContainerFixture fixture();

  protected abstract SchemaMigrationDialect dialect();

  /** The type of the archive's tags column before it could hold any number of tags. */
  protected abstract String oldTagsType();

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
    Instant cutoff = STORED.plusNanos(offsetNanos);
    int eligible = archive.findJobIdsForArchiving(cutoff, 1).size();
    long count = archive.countJobsForArchiving(cutoff);
    archive.archiveAndDeleteJobsBatch(List.of(job.getId()), "date bound", "tck");
    storeTimestamp("UPDATE scheduler_job_archive SET archived_at = ?");
    String archiveTimestamp = "SELECT archived_at FROM scheduler_job_archive";
    assertEquals(STORED, readTimestamp(archiveTimestamp));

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

  @Test
  void rejectedRowRollsBackTheWholeBatchAndOthersStillMove() throws SQLException {
    var jobs = fixture().store();
    var archive = fixture().archiveStore();
    // More rows than one INSERT holds. The rejected row comes last, after others were written.
    List<JobEntity> batch =
        IntStream.rangeClosed(0, 500)
            .mapToObj(
                i -> {
                  var job = fixture().newPendingJob();
                  job.setStatus(JobStatus.CANCELED);
                  job.setTimeoutSec(i);
                  return job;
                })
            .toList();
    jobs.bulkInsert(batch);
    List<UUID> ids = batch.stream().map(JobEntity::getId).toList();
    UUID bad = ids.get(500);
    var badTags = List.of("billing", "Café");
    jobs.insertTags(bad, badTags);
    Instant cutoff = Instant.now().plusSeconds(60);
    assertEquals(Set.copyOf(ids), Set.copyOf(archive.findJobIdsForArchiving(cutoff, 1000)));

    execute(
        "ALTER TABLE scheduler_job_archive ADD CONSTRAINT chk_test_archive CHECK (timeout_sec <> 500)");
    try {
      var failure =
          assertThrows(
              RuntimeException.class, () -> archive.archiveAndDeleteJobsBatch(ids, "test", "tck"));
      assertFalse(failure instanceof RatchetTransientStoreException);
      assertTrue(archive.findArchivedJobs(null, null, null, null, 1).isEmpty());
      assertEquals(501, archive.countJobsForArchiving(cutoff));

      assertEquals(500, archive.archiveAndDeleteJobsBatch(ids.subList(0, 500), "test", "tck"));
      assertEquals(List.of(bad), archive.findJobIdsForArchiving(cutoff, 1000));
      var kept = jobs.findById(bad).orElseThrow();
      assertEquals(500, kept.getTimeoutSec());
      assertEquals(Set.copyOf(badTags), Set.copyOf(kept.getTags()));
    } finally {
      execute("ALTER TABLE scheduler_job_archive DROP CONSTRAINT chk_test_archive");
    }
    assertEquals(1, archive.archiveAndDeleteJobsBatch(List.of(bad), "test", "tck"));
    var archived = archive.findArchivedJob(bad).orElseThrow();
    assertEquals(Set.copyOf(badTags), Set.of(archived.getTags().split(",")));
  }

  @Test
  void jobWithTooManyTagsForTheOldColumnIsArchivedAfterTheMigration() throws Exception {
    var jobs = fixture().store();
    var archive = fixture().archiveStore();
    var dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenAnswer(ignored -> fixture().openConnection());
    var migrator = new SchemaMigrator(dataSource, dialect());
    execute("ALTER TABLE scheduler_job_archive DROP COLUMN tags");
    execute("ALTER TABLE scheduler_job_archive ADD tags " + oldTagsType());
    try {
      recordAllMigrationsExceptTheWiderTags(migrator);
      var job = fixture().newPendingJob();
      job.setStatus(JobStatus.CANCELED);
      jobs.bulkInsert(List.of(job));
      var tags = IntStream.range(0, 10).mapToObj(i -> "t".repeat(60) + "-" + i).toList();
      jobs.insertTags(job.getId(), tags);
      List<UUID> ids = List.of(job.getId());
      assertThrows(
          RuntimeException.class, () -> archive.archiveAndDeleteJobsBatch(ids, "test", "tck"));
      assertEquals(ids, archive.findJobIdsForArchiving(Instant.now().plusSeconds(60), 10));

      assertEquals(1, migrator.migrate().appliedCount());

      assertEquals(1, archive.archiveAndDeleteJobsBatch(ids, "test", "tck"));
      var row = archive.findArchivedJob(job.getId()).orElseThrow();
      assertEquals(Set.copyOf(tags), Set.of(row.getTags().split(",")));
    } finally {
      migrator.migrate();
      execute("DELETE FROM ratchet_schema_version");
    }
  }

  private void recordAllMigrationsExceptTheWiderTags(SchemaMigrator migrator) throws Exception {
    execute(dialect().createVersionTableSql());
    execute("DELETE FROM ratchet_schema_version");
    try (var conn = fixture().openConnection();
        var insert = conn.prepareStatement(dialect().recordVersionSql())) {
      for (var script : migrator.discoverMigrations()) {
        if (script.resourceName().endsWith("__widen_archive_tags.sql")) continue;
        insert.setString(1, script.version());
        insert.setString(2, script.description());
        insert.setString(3, script.checksum());
        insert.executeUpdate();
      }
    }
  }

  private void execute(String sql) throws SQLException {
    try (var conn = fixture().openConnection();
        var statement = conn.createStatement()) {
      statement.execute(sql);
    }
  }
}
