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
import static com.mongodb.client.model.Updates.set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.entity.JobEntity;

class MongoArchiveOperationsIT extends BaseDocumentStoreIT {

  @Test
  void archiveAndDeleteJobsBatchMovesSourceJobsInsideMongoTransaction() {
    JobEntity first = complete(store().save(newPendingJob()));
    JobEntity second = complete(store().save(newPendingJob()));

    int archived =
        store()
            .archiveAndDeleteJobsBatch(
                List.of(first.getId(), second.getId()), "retention", "system");

    assertEquals(2, archived);
    assertTrue(store().findById(first.getId()).isEmpty());
    assertTrue(store().findById(second.getId()).isEmpty());

    Set<UUID> archivedOriginalIds =
        store().findArchivedJobs(null, null, null, null, 10).stream()
            .map(ArchivedJobEntity::getOriginalJobId)
            .collect(Collectors.toSet());
    assertEquals(Set.of(first.getId(), second.getId()), archivedOriginalIds);
  }

  private JobEntity complete(JobEntity job) {
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store().markJobSucceeded(job.getId(), null, null, Instant.now(), Instant.now(), 100L, 50L);
    return store().findById(job.getId()).orElseThrow();
  }

  @Test
  void unknownJobTypeRollsBackOnlyTheRejectedBatch() {
    var jobs = database().getCollection("scheduler_job");
    var archive = store();
    var good = complete(store().save(newPendingJob())).getId();
    var bad = complete(store().save(newPendingJob())).getId();
    jobs.updateOne(eq("_id", bad), set("job_type", "UNKNOWN"));

    var selected = archive.findJobIdsForArchiving(Instant.now().plusSeconds(60), 10);
    assertTrue(selected.contains(good));
    assertFalse(selected.contains(bad));
    var failure =
        assertThrows(
            RuntimeException.class,
            () -> archive.archiveAndDeleteJobsBatch(List.of(good, bad), "test", "tck"));
    assertFalse(failure instanceof RatchetTransientStoreException);
    for (var id : List.of(good, bad)) {
      assertTrue(archive.findArchivedJob(id).isEmpty());
      assertEquals(1, jobs.countDocuments(eq("_id", id)));
    }
    assertEquals(1, archive.archiveAndDeleteJobsBatch(List.of(good), "test", "tck"));
    assertTrue(archive.findArchivedJob(good).isPresent());
    assertTrue(store().findById(good).isEmpty());
    assertEquals(1, jobs.countDocuments(eq("_id", bad)));
  }
}
