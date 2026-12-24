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
import static com.mongodb.client.model.Updates.unset;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.tck.store.AbstractJobRetryStoreContract;

/** MongoDB contract test for {@code JobRetryStore} operations. */
class MongoJobRetryStoreContractTest extends AbstractJobRetryStoreContract {

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @Test
  void retryMaterializesMissingBatchCounters() {
    var id = persist(newBatchParentJob()).getId();
    persistBatch(id, 2);
    var child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(id);
    child.setStatus(JobStatus.FAILED);
    var saved = persist(child);
    var batches = fixture.database().getCollection("scheduler_batch");
    batches.updateOne(
        eq("_id", id),
        combine(unset("failed_items"), unset("child_run_time_ms"), unset("version")));

    assertTrue(store().resetFailedToPending(saved.getId()));

    var batch = batches.find(eq("_id", id)).first();
    assertNotNull(batch);
    assertEquals(0, batch.getInteger("failed_items"));
    assertEquals(0L, batch.getLong("child_run_time_ms"));
    assertEquals(1, batch.getInteger("version"));
  }

  @Test
  void signalTimeoutRetryMaterializesMissingCountersOnLegacyWaitingJob() {
    var job = newPendingJob();
    job.setStatus(JobStatus.WAITING);
    job.setSignalKey("approval");
    job.setSignalTimeout(Instant.now().minusSeconds(60));
    var saved = persist(job);
    fixture
        .database()
        .getCollection("scheduler_job")
        .updateOne(eq("_id", saved.getId()), combine(unset("attempts"), unset("version")));

    var scanned =
        store()
            .capability(SignalStore.class)
            .orElseThrow()
            .findTimedOutSignalJobs(Instant.now(), 1, null)
            .get(0);
    int attempts = store().findById(scanned.jobId()).orElseThrow().getAttempts();
    assertEquals(0, attempts);
    assertEquals(0, scanned.version());
    assertTrue(
        store()
            .retryWaitingAfterSignalTimeout(
                scanned.jobId(), "signal timeout", Instant.now(), attempts, scanned.version()));

    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, reloaded.getStatus());
    assertEquals(1, reloaded.getAttempts());
    assertEquals(1, reloaded.getVersion());
  }

  @Test
  void saveThatRetriesItsTransactionDoesNotRestoreAClearedMissingTargetTime() {
    var job = persist(newPendingJob());
    assertTrue(store().tryPickUpJob(job.getId(), "node-1"));
    var claimed = store().findById(job.getId()).orElseThrow();
    var now = Instant.now();
    assertTrue(
        store()
            .releaseClaimForMissingTarget(
                job.getId(), "class not found", now, 0, claimed.getClaimSeq(), now));
    assertTrue(store().tryPickUpJob(job.getId(), "node-2"));
    var stale = store().findById(job.getId()).orElseThrow();
    assertNotNull(stale.getTargetMissingSince());
    var replacements = new AtomicInteger();

    fixture.observeCommandEvents(
        event -> {
          if (!event.getCommandName().equals("update")
              || !event.getCommand().getString("update").getValue().equals("scheduler_job")
              || !event.getCommand().containsKey("txnNumber")
              || replacements.incrementAndGet() != 1) return;
          // The save has read the time. Clearing it now makes the save's transaction run again.
          assertTrue(store().clearMissingTarget(job.getId(), stale.getClaimSeq()));
        },
        () -> store().save(stale));

    assertTrue(replacements.get() > 1, "the save must have retried");
    assertNull(store().findById(job.getId()).orElseThrow().getTargetMissingSince());
  }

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
}
