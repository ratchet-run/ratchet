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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.RecordingEngine;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.SingleKeyProvider;

/** Base contract tests for {@code ArchiveStore}. */
public abstract class AbstractArchiveStoreContract implements JobStoreContractFixture {

  @BeforeEach
  @AfterEach
  void cleanupArchiveFixture() {
    cleanupStore();
  }

  protected enum ArchiveField {
    BACKOFF_POLICY("backoff_policy", BackoffPolicy.values()),
    JOB_TYPE("job_type", JobExecutionType.values()),
    STATUS(
        "terminal_status",
        Arrays.stream(JobStatus.values()).filter(JobStatus::isTerminal).toArray(JobStatus[]::new));

    public final String column;
    public final String sqlNames;

    ArchiveField(String column, Enum<?>[] values) {
      this.column = column;
      sqlNames =
          Arrays.stream(values)
              .map(value -> "'" + value.name() + "'")
              .collect(Collectors.joining(","));
    }
  }

  /** Widens or restores the column constraint for a rolling upgrade test. */
  protected void allowUnknownName(ArchiveField field, boolean allowed) {}

  protected void overwriteName(UUID jobId, ArchiveField field, String name) {
    throw new TestAbortedException("store does not expose raw enum writes");
  }

  @Test
  void archiveSkipsUnknownJobTypeBeforeLimit() throws InterruptedException {
    assertArchiveSkipsUnknown(ArchiveField.JOB_TYPE);
  }

  @Test
  void archiveSkipsUnknownStatusBeforeLimit() throws InterruptedException {
    assertArchiveSkipsUnknown(ArchiveField.STATUS);
  }

  private void assertArchiveSkipsUnknown(ArchiveField field) throws InterruptedException {
    var held = completeJob(persist(newPendingJob())).getId();
    waitPast(Instant.now());
    var first = completeJob(persist(newPendingJob())).getId();
    waitPast(Instant.now());
    var second = completeJob(persist(newPendingJob())).getId();
    var cutoff = Instant.now().plusSeconds(60);
    try {
      allowUnknownName(field, true);
      overwriteName(held, field, "FUTURE");
      assertEquals(2, archiveStore().countJobsForArchiving(cutoff));
      for (var expected : List.of(first, second)) {
        var ids = archiveStore().findJobIdsForArchiving(cutoff, 1);
        assertEquals(List.of(expected), ids);
        assertEquals(1, archiveStore().archiveAndDeleteJobsBatch(ids, "test", "tck"));
        assertTrue(archiveStore().findArchivedJob(expected).isPresent());
      }
      assertEquals(0, archiveStore().countJobsForArchiving(cutoff));
      assertTrue(archiveStore().findJobIdsForArchiving(cutoff, 1).isEmpty());
      assertTrue(archiveStore().findArchivedJob(held).isEmpty());
      overwriteName(held, field, field == ArchiveField.JOB_TYPE ? "SINGLE" : "SUCCEEDED");
      assertEquals(List.of(held), archiveStore().findJobIdsForArchiving(cutoff, 1));
    } finally {
      restoreConstraint(field);
    }
  }

  private void restoreConstraint(ArchiveField field) {
    try {
      cleanupStore();
    } finally {
      allowUnknownName(field, false);
    }
  }

  @Test
  void unsealedPartitionGenerationProtectsParentAndChildrenFromArchiveAndDlq() {
    var write = AbstractPartitionStoreContract.generation(this, UUID.randomUUID().toString(), 1);
    assertTrue(partitionStore().createOrAdvance(write));
    var child = newPendingJob();
    child.setId(write.rows().get(0).getChildJobId());
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child.setDependsOn(write.parent().getId());
    child = store().create(child);
    var branch = newPendingJob();
    branch.setJobType(JobExecutionType.WORKFLOW_BRANCH);
    branch.setDependsOn(write.parent().getId());
    branch = persist(branch);
    for (JobEntity job : List.of(write.parent(), child, branch)) {
      assertTrue(
          store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
      assertTrue(store().markJobFailedTerminal(job.getId(), "partition failure", 1, null));
    }
    Instant cutoff = Instant.now().plusSeconds(60);
    var candidates = archiveStore().findJobIdsForArchiving(cutoff, 100);
    assertEquals(List.of(branch.getId()), candidates);
    assertEquals(candidates.size(), archiveStore().countJobsForArchiving(cutoff));
    assertEquals(1, archiveStore().archiveAndDeleteJobsBatch(candidates, "partition-test", "tck"));
    assertEquals(0, store().deleteDlqOlderThan(cutoff));
    assertTrue(store().findById(write.parent().getId()).isPresent());
    assertTrue(store().findById(child.getId()).isPresent());
    assertTrue(partitionStore().markSealed(write.set().getSetId(), 1));
    candidates = archiveStore().findJobIdsForArchiving(cutoff, 100);
    assertEquals(2, candidates.size());
    assertEquals(2, archiveStore().countJobsForArchiving(cutoff));
    assertEquals(2, store().deleteDlqOlderThan(cutoff));
    assertTrue(store().findById(write.parent().getId()).isEmpty());
    assertTrue(store().findById(child.getId()).isEmpty());
    assertTrue(partitionStore().findPartitionSetById(write.set().getSetId()).isPresent());
    assertEquals(1, partitionStore().findPartitions(write.set().getSetId(), -1, 10).size());
  }

  @Test
  void archiveBatch_createsArchiveRecord() {
    var job = persist(newPendingJob());
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    // Fixed instants avoid wall-clock resolution hazards on fast CI machines where two
    // Instant.now() calls within the same millisecond produce equal start/end times.
    store()
        .markJobSucceeded(
            job.getId(), null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 100L, 50L);
    var completed = store().findById(job.getId()).orElseThrow();

    archiveStore().archiveAndDeleteJobsBatch(List.of(completed.getId()), "test", "tck");
    var archived = archiveStore().findArchivedJob(completed.getId()).orElseThrow();

    assertNotNull(archived, "The archive should contain the moved row");
    assertEquals(
        completed.getId(),
        archived.getOriginalJobId(),
        "Archived entity should reference the original job ID");
  }

  @Test
  void findArchivedJob_returnsNewestRowForOriginalIdUntilPurged() throws InterruptedException {
    var archives = archiveStore();
    assertTrue(archives.findArchivedJob(UUID.randomUUID()).isEmpty());
    var other = completeJob(persist(newPendingJob()));
    var first = completeJob(persist(newPendingJob()));
    UUID originalId = first.getId();

    assertEquals(
        1, archives.archiveAndDeleteJobsBatch(List.of(first.getId()), "lookup-test", "tck"));
    var older = archives.findArchivedJob(originalId).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, older.getFinalStatus());
    waitPast(older.getArchivedAt());

    // A job re-created under the same id gives that original id a second, newer archive row.
    var again = newPendingJob();
    again.setId(originalId);
    var second = failJob(store().create(again));
    assertEquals(
        1, archives.archiveAndDeleteJobsBatch(List.of(second.getId()), "lookup-test", "tck"));
    var newer = archives.findArchivedJob(originalId).orElseThrow();
    assertEquals(
        JobStatus.FAILED,
        newer.getFinalStatus(),
        "findArchivedJob should return the newest archive row for the original id");
    assertTrue(newer.getArchivedAt().isAfter(older.getArchivedAt()));
    assertEquals(originalId, newer.getOriginalJobId());
    assertEquals(second.getJobType(), newer.getJobType());
    waitPast(newer.getArchivedAt());

    // Another job's row is now the newest overall, so the lookup must still filter by id.
    assertEquals(
        1, archives.archiveAndDeleteJobsBatch(List.of(other.getId()), "lookup-test", "tck"));
    assertEquals(newer.getId(), archives.findArchivedJob(originalId).orElseThrow().getId());
    var otherRow = archives.findArchivedJob(other.getId()).orElseThrow();
    assertEquals(other.getId(), otherRow.getOriginalJobId());
    assertTrue(
        archives.findArchivedJob(UUID.randomUUID()).isEmpty(),
        "an unknown original id should find nothing while archive rows exist");

    assertEquals(3, archives.purgeArchivedJobs(otherRow.getArchivedAt().plusSeconds(1)));
    assertTrue(archives.findArchivedJob(originalId).isEmpty());
    assertTrue(archives.findArchivedJob(other.getId()).isEmpty());
  }

  /** Waits until the clock is past a stored archive timestamp by more than a millisecond. */
  private static void waitPast(Instant archivedAt) throws InterruptedException {
    while (!Instant.now().isAfter(archivedAt.plusMillis(1))) {
      Thread.sleep(1);
    }
  }

  @Test
  void findArchivedJobs_returnsByTargetClass() {
    var job = persist(newPendingJob());
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store()
        .markJobSucceeded(
            job.getId(), null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 100L, 50L);
    var completed = store().findById(job.getId()).orElseThrow();
    archiveStore().archiveAndDeleteJobsBatch(List.of(completed.getId()), "test", "tck");

    var results =
        archiveStore().findArchivedJobs(completed.getPayload().target(), null, null, null, 10);

    assertFalse(results.isEmpty(), "findArchivedJobs should return the archived job");
    assertEquals(
        completed.getId(),
        results.get(0).getOriginalJobId(),
        "Archived result should match the original job");
  }

  @Test
  void archiveAndDeleteJobsBatch_movesMultipleJobs() {
    var job1 = completeJob(persist(newPendingJob()));
    var job2 = completeJob(persist(newPendingJob()));

    int count =
        archiveStore()
            .archiveAndDeleteJobsBatch(List.of(job1.getId(), job2.getId()), "batch-test", "tck");

    assertEquals(2, count, "archiveAndDeleteJobsBatch should move both jobs");
    assertTrue(store().findById(job1.getId()).isEmpty(), "first active job should be deleted");
    assertTrue(store().findById(job2.getId()).isEmpty(), "second active job should be deleted");
  }

  @Test
  void archivesUnknownBackoffPolicyAsNone() {
    var job1 = newPendingJob();
    var job2 = newPendingJob();
    job1.setBackoffPolicy(BackoffPolicy.FIXED);
    job2.setBackoffPolicy(BackoffPolicy.FIXED);
    UUID first = completeJob(persist(job1)).getId();
    UUID second = completeJob(persist(job2)).getId();

    try {
      // A newer version can add a policy during a rolling upgrade.
      allowUnknownName(ArchiveField.BACKOFF_POLICY, true);
      overwriteName(first, ArchiveField.BACKOFF_POLICY, "FIBONACCI");

      assertEquals(
          2, archiveStore().archiveAndDeleteJobsBatch(List.of(first, second), "test", "tck"));
      assertTrue(store().findMetadataById(first).isEmpty());
      assertTrue(store().findMetadataById(second).isEmpty());
      assertEquals(
          BackoffPolicy.NONE,
          archiveStore().findArchivedJob(first).orElseThrow().getBackoffPolicy());
      assertEquals(
          BackoffPolicy.FIXED,
          archiveStore().findArchivedJob(second).orElseThrow().getBackoffPolicy());
    } finally {
      restoreConstraint(ArchiveField.BACKOFF_POLICY);
    }
  }

  @Test
  void archiveAndDeleteJobsBatch_staleMemberRollsBackWholeMove() {
    var terminal = completeJob(persist(newPendingJob()));
    var retried = failJob(persist(newPendingJob()));
    var staleSnapshot = store().findById(retried.getId()).orElseThrow();
    assertTrue(store().resetFailedToPending(retried.getId()), "retry precondition");

    assertThrows(
        RuntimeException.class,
        () ->
            archiveStore()
                .archiveAndDeleteJobsBatch(
                    List.of(terminal.getId(), staleSnapshot.getId()), "stale-batch-test", "tck"));

    assertTrue(store().findById(terminal.getId()).isPresent(), "terminal job should roll back");
    assertEquals(
        JobStatus.PENDING,
        store().findById(retried.getId()).orElseThrow().getStatus(),
        "retried job should survive");
    assertTrue(
        archiveStore().findArchivedJobs(null, null, null, null, 10).isEmpty(),
        "failed batch must leave no archive rows");

    var refreshedTerminal = store().findById(terminal.getId()).orElseThrow();
    var completedRetry = completeJob(store().findById(retried.getId()).orElseThrow());
    int retriedCount =
        archiveStore()
            .archiveAndDeleteJobsBatch(
                List.of(refreshedTerminal.getId(), completedRetry.getId()),
                "retry-batch-test",
                "tck");

    assertEquals(2, retriedCount, "a fresh retry should move the whole batch once");
    assertTrue(store().findById(terminal.getId()).isEmpty(), "retried terminal job should move");
    assertTrue(store().findById(retried.getId()).isEmpty(), "retried live job should move");
    assertEquals(
        2,
        archiveStore().findArchivedJobs(null, null, null, null, 10).size(),
        "retry should leave one archive row per job");
  }

  @Test
  void archiveAndDeleteJobsBatch_preservesPropertiesAndRemovesHotRows() {
    // The probe-backed accessors abort (conformance N/A) when the store does not advertise the
    // capability; a plain return would report a vacuous PASS.
    var extensions = propertyStore();

    var job = newPendingJob();
    job.setBusinessKey("archive-extension-" + job.getId());
    job = persist(job);
    extensions.putProperty(job.getId(), "ratchet-tck.archive", "preserved");
    var terminal = completeJob(job);

    archiveStore()
        .archiveAndDeleteJobsBatch(List.of(terminal.getId()), "extension-batch-test", "tck");

    var archived =
        archiveStore().findArchivedJobs(null, terminal.getBusinessKey(), null, null, 10).get(0);
    assertTrue(
        archived.getProperties().contains("\"ratchet-tck.archive\"")
            && archived.getProperties().contains("\"preserved\""),
        () -> "archive should preserve extension properties: " + archived.getProperties());
    assertTrue(
        extensions.getProperty(job.getId(), "ratchet-tck.archive").isEmpty(),
        "hot extension properties should be removed");
  }

  @Test
  void archiveAndDeleteJobsBatch_preservesStateAndRemovesHotRows() {
    var extensions = stateStore();

    var job = newPendingJob();
    job.setBusinessKey("archive-extension-" + job.getId());
    job = persist(job);
    extensions.initState(job.getId(), "ratchet-tck", "{\"step\":1}");
    var terminal = completeJob(job);

    archiveStore()
        .archiveAndDeleteJobsBatch(List.of(terminal.getId()), "extension-batch-test", "tck");

    var archived =
        archiveStore().findArchivedJobs(null, terminal.getBusinessKey(), null, null, 10).get(0);
    assertTrue(
        archived.getExtensionState().contains("\"namespace\"")
            && archived.getExtensionState().contains("\"ratchet-tck\""),
        () -> "archive should preserve extension state: " + archived.getExtensionState());
    assertTrue(
        extensions.getState(job.getId(), "ratchet-tck").isEmpty(),
        "hot extension state should be removed");
  }

  @Test
  void findJobIdsForArchiving_excludesRecentJobs() {
    persist(newPendingJob());

    var candidates = archiveStore().findJobIdsForArchiving(Instant.now().minusSeconds(3600), 10);

    assertTrue(
        candidates.isEmpty(),
        "A job created just now should not be eligible for archiving with a 1-hour cutoff");
  }

  @Test
  void countJobsForArchiving_matchesFindCount() {
    persist(newPendingJob());

    Instant cutoff = Instant.now().minusSeconds(3600);
    long count = archiveStore().countJobsForArchiving(cutoff);
    var candidates = archiveStore().findJobIdsForArchiving(cutoff, 100);

    assertEquals(
        count, candidates.size(), "countJobsForArchiving and findJobIdsForArchiving should agree");
  }

  @Test
  void purgeArchivedJobs_removesOldArchives() {
    var job = completeJob(persist(newPendingJob()));
    archiveStore().archiveAndDeleteJobsBatch(List.of(job.getId()), "purge-test", "tck");
    var archived = archiveStore().findArchivedJob(job.getId()).orElseThrow();

    int purged = archiveStore().purgeArchivedJobs(archived.getArchivedAt().plusMillis(1));

    assertEquals(1, purged, "purgeArchivedJobs should remove exactly the one archived record");
  }

  @Test
  void findArchivedJobs_filtersByBusinessKey() {
    var job1 = newPendingJob();
    job1.setBusinessKey("bk-archive-1");
    job1 = completeJob(persist(job1));
    archiveStore().archiveAndDeleteJobsBatch(List.of(job1.getId()), "test", "tck");

    var job2 = newPendingJob();
    job2.setBusinessKey("bk-archive-2");
    job2 = completeJob(persist(job2));
    archiveStore().archiveAndDeleteJobsBatch(List.of(job2.getId()), "test", "tck");

    var results = archiveStore().findArchivedJobs(null, "bk-archive-1", null, null, 10);

    assertEquals(1, results.size(), "findArchivedJobs should filter by businessKey");
    assertEquals("bk-archive-1", results.get(0).getBusinessKey());
  }

  @Test
  void findArchivedJobs_emptyStore_returnsEmptyList() {
    var results = archiveStore().findArchivedJobs(null, null, null, null, 10);

    assertTrue(results.isEmpty(), "findArchivedJobs on empty store should return empty list");
  }

  private JobEntity completeJob(JobEntity job) {
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store()
        .markJobSucceeded(
            job.getId(), null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 100L, 50L);
    return store().findById(job.getId()).orElseThrow();
  }

  private JobEntity failJob(JobEntity job) {
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store().markJobFailedTerminal(job.getId(), "boom", 1, null);
    return store().findById(job.getId()).orElseThrow();
  }

  private static String largeFailureText() {
    return "é".repeat(256 * 1024 / 2);
  }

  @Test
  void archiveBatch_preservesLargeMultibyteFinalError() {
    var job = persist(newPendingJob());
    String error = largeFailureText();
    store().compareAndSwapStatus(job.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    assertTrue(store().markJobFailedTerminal(job.getId(), error, 1, null));
    var failed = store().findById(job.getId()).orElseThrow();
    assertEquals(error, failed.getLastError());
    archiveStore().archiveAndDeleteJobsBatch(List.of(failed.getId()), "test", "tck");
    var archived =
        archiveStore().findArchivedJobs(failed.getPayload().target(), null, null, null, 10).stream()
            .filter(row -> row.getOriginalJobId().equals(job.getId()))
            .findFirst()
            .orElseThrow();
    assertEquals(error, archived.getFinalError());
  }

  /** A job can have any number of tags, so the archive must not limit their total length. */
  @Test
  void archiveBatch_preservesAllTagsOfJobsWithManyTags() {
    // Joined, each tag adds 125 bytes in 65 characters. The sizes go past 512 characters and past
    // 4,000, 32,767 and 65,535 bytes, where SQL types and binds have limits. The short and empty
    // tag sets around them share the same INSERT.
    List<UUID> ids = new ArrayList<>();
    List<Set<String>> submitted = new ArrayList<>();
    for (int count : List.of(0, 1, 600, 10, 0, 300, 40, 100, 1)) {
      var tags =
          IntStream.range(0, count)
              .mapToObj(i -> "🚀東京-%04d-".formatted(i) + "é".repeat(54))
              .toArray(String[]::new);
      submitted.add(Set.of(tags));
      ids.add(completeJob(persist(newPendingJob(tags))).getId());
    }

    assertEquals(ids.size(), archiveStore().archiveAndDeleteJobsBatch(ids, "test", "tck"));

    var listed =
        archiveStore().findArchivedJobs(null, null, null, null, 100).stream()
            .collect(Collectors.toMap(ArchivedJobEntity::getOriginalJobId, row -> row));
    for (int i = 0; i < ids.size(); i++) {
      UUID id = ids.get(i);
      assertTrue(store().findById(id).isEmpty());
      assertEquals(submitted.get(i), tagsOf(archiveStore().findArchivedJob(id).orElseThrow()));
      assertEquals(submitted.get(i), tagsOf(listed.get(id)));
    }
  }

  private static Set<String> tagsOf(ArchivedJobEntity row) {
    return row.getTags() == null ? Set.of() : Set.of(row.getTags().split(","));
  }

  @Test
  void missingKeyDoesNotBlockSelectionOrMove() {
    try {
      var engine = new RecordingEngine();
      EncryptionHolder.install(
          List.of(engine), RecordingEngine.ALGORITHM_ID, new SingleKeyProvider(), false);
      var job = newPendingJob();
      job.setEncryptedPayload(true);
      job.setPayload(protectedPayload("job-secret"));
      job.setParams(Map.of("account", "param-secret"));
      job.setOnSuccessPayload(protectedPayload("success-secret"));
      job.setOnFailurePayload(protectedPayload("failure-secret"));
      UUID id = completeJob(persist(job)).getId();
      for (String value :
          List.of("job-secret", "param-secret", "success-secret", "failure-secret")) {
        assertTrue(engine.encryptedPlaintexts.stream().anyMatch(text -> text.contains(value)));
      }
      EncryptionHolder.install(
          List.of(new RecordingEngine()), RecordingEngine.ALGORITHM_ID, new RemovedKey(), false);
      var ids = archiveStore().findJobIdsForArchiving(Instant.now().plusSeconds(60), 10);
      assertEquals(List.of(id), ids);
      assertEquals(1, archiveStore().archiveAndDeleteJobsBatch(ids, "test", "tck"));
      var row = archiveStore().findArchivedJob(id).orElseThrow();
      assertEquals("com.example.Svc", row.getTargetClass());
      assertEquals("charge", row.getMethodName());
      assertEquals("com.example.Svc#charge", row.getPayloadSummary());
      assertTrue(store().findById(id).isEmpty());
    } finally {
      EncryptionHolder.disable();
    }
  }

  private static JobPayload protectedPayload(String value) {
    return new JobPayload(
        "com.example.Svc", "charge", "(Ljava/lang/String;)V", true, List.of(value), null);
  }

  private static final class RemovedKey implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      return new SingleKeyProvider().currentKey();
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new PayloadDecryptionException("Removed key");
    }
  }

  @Test
  void findJobIdsForArchiving_returnsOldestFirstUpToLimit() throws InterruptedException {
    List<UUID> oldestFirst = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      oldestFirst.add(completeJob(persist(newPendingJob())).getId());
      waitPast(Instant.now());
    }
    Instant cutoff = Instant.now().plusSeconds(60);

    assertEquals(oldestFirst.subList(0, 2), archiveStore().findJobIdsForArchiving(cutoff, 2));
    assertEquals(oldestFirst, archiveStore().findJobIdsForArchiving(cutoff, 10));
  }

  @Test
  void movesLargeBatchInOneCall() {
    var jobs =
        IntStream.range(0, 2200)
            .mapToObj(
                i -> {
                  var job = newPendingJob();
                  job.setStatus(JobStatus.SUCCEEDED);
                  return job;
                })
            .toList();
    store().bulkInsert(jobs);
    var ids = jobs.stream().map(JobEntity::getId).toList();
    assertEquals(2200, archiveStore().archiveAndDeleteJobsBatch(ids, "test", "tck"));
    assertTrue(store().findByIds(ids).isEmpty());
    assertEquals(2200, archiveStore().findArchivedJobs(null, null, null, null, 2200).size());
  }

  @Test
  void preservesTerminalColumns() {
    for (JobStatus status : List.of(JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELED)) {
      var job = newPendingJob("archive-tag");
      job.setCronExpr("0 0 2 * * ?");
      job.setBusinessKey("archive-" + status);
      UUID id = persist(job).getId();
      if (status == JobStatus.CANCELED) {
        assertTrue(store().cancelJob(id));
      } else {
        assertTrue(store().compareAndSwapStatus(id, JobStatus.PENDING, JobStatus.RUNNING, null));
        if (status == JobStatus.FAILED)
          assertTrue(store().markJobFailedTerminal(id, "boom", 2, null));
        else
          assertTrue(
              store()
                  .markJobSucceeded(
                      id,
                      "42",
                      "java.lang.Long",
                      Instant.EPOCH,
                      Instant.EPOCH.plusSeconds(1),
                      1000L,
                      50L));
      }
      var before = store().findById(id).orElseThrow();
      assertEquals(status, before.getStatus());
      assertEquals(1, archiveStore().archiveAndDeleteJobsBatch(List.of(id), "test", "tck"));
      var row = archiveStore().findArchivedJob(id).orElseThrow();
      assertNotNull(row.getId());
      assertNotNull(row.getArchivedAt());
      assertEquals("test", row.getArchiveReason());
      assertEquals("tck", row.getArchivedBy());
      assertEquals(before.getTargetClass() + "#" + before.getMethodName(), row.getPayloadSummary());
      assertEquals(List.of("archive-tag"), before.getTags());
      assertEquals(String.join(",", before.getTags()), row.getTags());
      assertEquals(before.getId(), row.getOriginalJobId());
      assertEquals(before.getStatus(), row.getFinalStatus());
      assertEquals(before.getJobType(), row.getJobType());
      assertEquals(before.getPriority(), row.getPriority());
      assertEquals(before.getAttempts(), row.getTotalAttempts());
      assertEquals(before.getMaxRetries(), row.getMaxRetries());
      assertEquals(before.getBackoffPolicy(), row.getBackoffPolicy());
      assertEquals(before.getBackoffParamMs(), row.getBackoffParamMs());
      assertEquals(before.getTimeoutSec(), row.getTimeoutSec());
      assertEquals(before.getTargetClass(), row.getTargetClass());
      assertEquals(before.getMethodName(), row.getMethodName());
      assertEquals(before.getBusinessKey(), row.getBusinessKey());
      assertEquals(before.getCronExpr(), row.getCronExpr());
      assertEquals(before.getZoneId(), row.getZoneId());
      assertEquals(before.getScheduledTime(), row.getOriginalScheduledTime());
      assertEquals(before.getCreatedAt(), row.getOriginalCreatedAt());
      assertEquals(before.getExecutionStartTime(), row.getFirstExecutionTime());
      assertEquals(before.getExecutionEndTime(), row.getCompletionTime());
      assertEquals(before.getExecutionDurationMs(), row.getTotalExecutionTimeMs());
      assertEquals(before.getQueueWaitMs(), row.getQueueWaitMs());
      assertEquals(before.getJobResult(), row.getJobResult());
      assertEquals(before.getResultType(), row.getResultType());
      assertEquals(before.getLastError(), row.getFinalError());
      assertEquals(before.getDependsOn(), row.getDependedOn());
      assertEquals(before.getSupersededBy(), row.getSupersededBy());
    }
  }
}
