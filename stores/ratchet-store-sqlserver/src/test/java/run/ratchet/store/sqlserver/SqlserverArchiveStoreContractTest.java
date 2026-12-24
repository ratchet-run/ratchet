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

import static run.ratchet.tck.store.JpaContainerFixture.archiveColumn;
import static run.ratchet.tck.store.JpaContainerFixture.archiveSqlNames;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.tck.store.AbstractArchiveStoreContract;

class SqlserverArchiveStoreContractTest extends AbstractArchiveStoreContract {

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
      update.setBytes(2, UuidByteArrayConverter.toBytes(id));
      if (update.executeUpdate() != 1) throw new AssertionError("No row for " + id);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void archiveBatchSpansParameterLimitAndDefaultBatchSize() {
    for (int size : List.of(63, 64, 1000, 2101)) {
      cleanupStore();
      var jobs = new ArrayList<JobEntity>();
      for (int i = 0; i < size; i++) {
        var job = newPendingJob();
        job.setStatus(JobStatus.SUCCEEDED);
        jobs.add(job);
      }
      store().bulkInsert(jobs);
      var ids = jobs.stream().map(JobEntity::getId).toList();
      Assertions.assertEquals(
          size, archiveStore().archiveAndDeleteJobsBatch(ids, "parameter-boundary", "tck"));
      for (int start = 0; start < ids.size(); start += 1000) {
        Assertions.assertTrue(
            store().findByIds(ids.subList(start, Math.min(start + 1000, ids.size()))).isEmpty());
      }
      Assertions.assertEquals(
          size, archiveStore().findArchivedJobs(null, null, null, null, size).size());
    }
  }

  @Test
  void laterDeleteFailureRollsBackAlreadyArchivedAndDeletedPrefix() {
    var jobs = new ArrayList<JobEntity>();
    for (int i = 0; i < 1001; i++) {
      var job = newPendingJob();
      job.setStatus(JobStatus.SUCCEEDED);
      jobs.add(job);
    }
    store().bulkInsert(jobs);
    var ids = jobs.stream().map(JobEntity::getId).toList();
    var prefixDeleted = new AtomicInteger();
    fixture.observeNativeQueries(
        (sql, event) -> {
          if (event.completed()
              && event.operation().equals("executeUpdate")
              && sql.startsWith("DELETE FROM scheduler_job WHERE job_id IN")) {
            if (prefixDeleted.get() == 1000)
              throw new IllegalStateException("Injected failure after deleting the prefix");
            Assertions.assertEquals(500, ((Number) event.result()).intValue());
            prefixDeleted.addAndGet(500);
          }
        });
    try {
      Assertions.assertThrows(
          RuntimeException.class,
          () -> archiveStore().archiveAndDeleteJobsBatch(ids, "later-chunk-failure", "tck"));
    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
    }
    Assertions.assertEquals(1000, prefixDeleted.get());
    Assertions.assertEquals(
        1000,
        store().findByIds(jobs.subList(0, 1000).stream().map(JobEntity::getId).toList()).size());
    Assertions.assertEquals(
        JobStatus.SUCCEEDED, store().findById(jobs.get(1000).getId()).orElseThrow().getStatus());
    Assertions.assertTrue(archiveStore().findArchivedJobs(null, null, null, null, 1100).isEmpty());
  }
}
