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
package run.ratchet.store.mongodb;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractArchiveStoreContract;

/** MongoDB contract test for {@code ArchiveStore} operations. */
class MongoArchiveStoreContractTest extends AbstractArchiveStoreContract {

  private static final Instant ARCHIVE_NOW = Instant.parse("2026-05-09T12:34:56Z");
  private static final MongoTestFixture fixture = new MongoTestFixture();

  @AfterAll
  static void closeFixture() {
    fixture.close();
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
  protected void overwriteName(UUID id, ArchiveField field, String name) {
    String key =
        switch (field) {
          case BACKOFF_POLICY -> MongoFieldNames.BACKOFF_POLICY;
          case JOB_TYPE -> MongoFieldNames.JOB_TYPE;
          case STATUS -> MongoFieldNames.STATUS;
        };
    overwriteName(id, key, name);
  }

  @Test
  void archiveSkipsUnknownPausedFromStatusBeforeLimit() throws InterruptedException {
    assertArchiveSkipsUnknown(
        (id, name) -> overwriteName(id, MongoFieldNames.PAUSED_FROM_STATUS, name),
        JobStatus.PENDING.name());
  }

  private void overwriteName(UUID id, String key, String name) {
    var result =
        fixture.database().getCollection("scheduler_job").updateOne(eq("_id", id), set(key, name));
    assertEquals(1, result.getMatchedCount());
  }

  @Test
  void archiveBatch_usesConfiguredClockForArchivedAt() {
    var job = persist(newPendingJob());
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store().markJobSucceeded(job.getId(), null, null, ARCHIVE_NOW, ARCHIVE_NOW, 100L, 50L);
    var completed = store().findById(job.getId()).orElseThrow();

    fixture
        .archiveOperations(Clock.fixed(ARCHIVE_NOW, ZoneOffset.UTC))
        .archiveAndDeleteJobsBatch(List.of(completed.getId()), "test", "tck");
    var archived = archiveStore().findArchivedJob(completed.getId()).orElseThrow();
    assertEquals(ARCHIVE_NOW, archived.getArchivedAt());
  }

  @Test
  void nullBackoffPolicyDoesNotStopTheBatch() {
    var damaged = persist(newPendingJob()).getId();
    var intact = newPendingJob();
    intact.setBackoffPolicy(BackoffPolicy.FIXED);
    persist(intact);
    for (var id : List.of(damaged, intact.getId())) {
      assertTrue(
          store().compareAndSwapStatus(id, JobStatus.PENDING, JobStatus.CANCELED, "no longer"));
    }
    overwriteName(damaged, ArchiveField.BACKOFF_POLICY, null);

    assertEquals(
        2,
        archiveStore().archiveAndDeleteJobsBatch(List.of(damaged, intact.getId()), "test", "tck"));

    assertEquals(
        BackoffPolicy.NONE,
        archiveStore().findArchivedJob(damaged).orElseThrow().getBackoffPolicy());
    assertEquals(
        BackoffPolicy.FIXED,
        archiveStore().findArchivedJob(intact.getId()).orElseThrow().getBackoffPolicy());
  }

  @Test
  void findJobIdsForArchiving_usesTerminatedAtInsteadOfUpdatedAt() {
    var job = persist(newPendingJob());
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store()
        .markJobSucceeded(
            job.getId(), null, null, ARCHIVE_NOW, ARCHIVE_NOW.plusSeconds(1), 100L, 50L);

    fixture
        .database()
        .getCollection("scheduler_job")
        .updateOne(
            eq("_id", job.getId()),
            combine(
                set("updated_at", DocumentMapper.toDate(ARCHIVE_NOW.minusSeconds(3600))),
                set("terminated_at", DocumentMapper.toDate(ARCHIVE_NOW))));

    var candidates = archiveStore().findJobIdsForArchiving(ARCHIVE_NOW.minusSeconds(1800), 10);

    assertTrue(
        candidates.isEmpty(),
        "Mongo archiving must use terminated_at, not an older updated_at value");
  }
}
