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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;

/** Base contract tests for {@code JobAnalyticsStore} (aggregate counts and grouped metrics). */
public abstract class AbstractJobAnalyticsStoreContract implements JobStoreContractFixture {

  private static final Instant NOW = Instant.parse("2026-01-15T12:00:00Z");

  @BeforeEach
  @AfterEach
  void cleanupAnalyticsFixture() {
    cleanupStore();
  }

  @Test
  void countJobsByStatuses_returnsGroupedStatusCounts() {
    persist(newPendingJob());

    var running = persist(newPendingJob());
    store().compareAndSwapStatus(running.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    var succeeded = persist(newPendingJob());
    store().compareAndSwapStatus(succeeded.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store().markJobSucceeded(succeeded.getId(), null, null, Instant.now(), Instant.now(), 0L, 0L);

    Map<JobStatus, Long> counts = analyticsStore().countJobsByStatuses();

    assertEquals(1L, counts.get(JobStatus.PENDING));
    assertEquals(1L, counts.get(JobStatus.RUNNING));
    assertEquals(1L, counts.get(JobStatus.SUCCEEDED));
  }

  @Test
  void countPendingJobsByPriorities_returnsGroupedPendingCounts() {
    JobEntity high = newPendingJob();
    high.setPriority(JobPriority.HIGH);
    persist(high);

    JobEntity critical = newPendingJob();
    critical.setPriority(JobPriority.CRITICAL);
    persist(critical);

    JobEntity running = newPendingJob();
    running.setPriority(JobPriority.HIGH);
    JobEntity savedRunning = persist(running);
    store().compareAndSwapStatus(savedRunning.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    Map<JobPriority, Long> counts = analyticsStore().countPendingJobsByPriorities();

    assertEquals(1L, counts.get(JobPriority.HIGH));
    assertEquals(1L, counts.get(JobPriority.CRITICAL));
  }

  @Test
  void countPendingJobsByTypes_returnsGroupedPendingCounts() {
    JobEntity single = newPendingJob();
    single.setJobType(JobExecutionType.SINGLE);
    persist(single);

    JobEntity child = newPendingJob();
    child.setJobType(JobExecutionType.BATCH_CHILD);
    persist(child);

    JobEntity running = newPendingJob();
    running.setJobType(JobExecutionType.SINGLE);
    JobEntity savedRunning = persist(running);
    store().compareAndSwapStatus(savedRunning.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    Map<JobExecutionType, Long> counts = analyticsStore().countPendingJobsByTypes();

    assertEquals(1L, counts.get(JobExecutionType.SINGLE));
    assertEquals(1L, counts.get(JobExecutionType.BATCH_CHILD));
  }

  @Test
  void openBatchWithARunningItemHasNoJobThatWaitsForAWorker() {
    persistPendingAt(JobExecutionType.BATCH_PARENT, NOW.minusSeconds(3600));
    var item = newPendingJob();
    item.setJobType(JobExecutionType.BATCH_CHILD);
    item.setStatus(JobStatus.RUNNING);
    item.setScheduledTime(NOW.minusSeconds(3600));
    persist(item);

    assertEquals(
        1L,
        analyticsStore().countPendingJobsByType(JobExecutionType.BATCH_PARENT),
        "the parent of an open batch is pending");
    assertEquals(0L, analyticsStore().countReadyJobs(NOW));
    assertEquals(Optional.empty(), analyticsStore().getOldestPendingJobTime());
  }

  @Test
  void readyCountAndOldestPendingTimeCoverEveryJobTypeThatWorkersClaim() {
    persistPendingAt(JobExecutionType.BATCH_PARENT, NOW.minusSeconds(3600));
    Instant scheduledTime = NOW;
    long ready = 0;
    for (JobExecutionType jobType :
        List.of(
            JobExecutionType.SINGLE,
            JobExecutionType.BATCH_CHILD,
            JobExecutionType.CHAIN_STEP,
            JobExecutionType.WORKFLOW_BRANCH)) {
      persistPendingAt(jobType, scheduledTime);

      assertEquals(++ready, analyticsStore().countReadyJobs(NOW), "ready with " + jobType);
      assertEquals(
          Optional.of(scheduledTime),
          analyticsStore().getOldestPendingJobTime(),
          "oldest with " + jobType);
      scheduledTime = scheduledTime.minusSeconds(60);
    }
  }

  @Test
  void jobThatIsNotDueIsNotReadyAndNeverHidesADueJob() {
    Instant locked = Instant.parse("9999-12-31T23:59:59Z");
    persistPendingAt(JobExecutionType.BATCH_PARENT, NOW.minusSeconds(3600));
    persistPendingAt(JobExecutionType.WORKFLOW_BRANCH, locked);

    assertEquals(0L, analyticsStore().countReadyJobs(NOW));
    assertEquals(Optional.of(locked), analyticsStore().getOldestPendingJobTime());

    persistPendingAt(JobExecutionType.SINGLE, NOW);

    assertEquals(1L, analyticsStore().countReadyJobs(NOW));
    assertEquals(Optional.of(NOW), analyticsStore().getOldestPendingJobTime());
  }

  @Test
  void reservedParamPrefixesSurviveLoadingAndGrouping() {
    var job = newPendingJob();
    var params = Map.of("first", "rcph:e:_w==", "second", "rcph:p:x");
    job.setParams(params);
    var saved = persist(job);
    store().insertTags(saved.getId(), List.of("prefix-tag"));

    assertEquals(params, store().findById(saved.getId()).orElseThrow().getParams());
    params.forEach(
        (key, value) ->
            assertEquals(
                Map.of(value, 1L), analyticsStore().countJobsByParamForTag("prefix-tag", key)));
  }

  @Test
  void countJobsByParamForTag_supportsLiteralParamKeysWithDots() {
    var first = newPendingJob();
    first.setParams(Map.of("loadtest.enqueue.node", "node-a"));
    first = persist(first);
    store().insertTags(first.getId(), List.of("run-tag"));

    var second = newPendingJob();
    second.setParams(Map.of("loadtest.enqueue.node", "node-a"));
    second = persist(second);
    store().insertTags(second.getId(), List.of("run-tag"));

    var third = newPendingJob();
    third.setParams(Map.of("loadtest.enqueue.node", "node-b"));
    third = persist(third);
    store().insertTags(third.getId(), List.of("run-tag"));

    Map<String, Long> counts =
        analyticsStore().countJobsByParamForTag("run-tag", "loadtest.enqueue.node");

    assertEquals(2L, counts.get("node-a"));
    assertEquals(1L, counts.get("node-b"));
  }

  /** Checks how the store represents a job written without parameters. */
  protected void assertParamsAbsentAfterNullWrite(JobEntity job) {
    assertNull(job.getParams());
  }

  @Test
  void taggedParamCountsDoNotDropLongStoredStrings() {
    String key = "probe.value";
    String tag = "tagged-param-length-probe";
    String nullTag = "tagged-param-null-probe";
    String missingTag = "tagged-param-missing-probe";
    String atLimit = "a".repeat(4000);
    String overLimit = atLimit + "b";
    String distinctOverLimit = atLimit + "c";
    for (String value : List.of(atLimit, overLimit, distinctOverLimit, overLimit)) {
      var job = newPendingJob();
      job.setParams(Map.of(key, value));
      var saved = persist(job);
      store().insertTags(saved.getId(), List.of(tag));
      var observed = store().findById(saved.getId()).orElseThrow().getParams().get(key);
      assertEquals(value.length(), observed.length());
      assertEquals(value, observed);
    }

    var nullParams = newPendingJob();
    nullParams.setParams(null);
    nullParams = persist(nullParams);
    store().insertTags(nullParams.getId(), List.of(tag, nullTag));
    assertParamsAbsentAfterNullWrite(store().findById(nullParams.getId()).orElseThrow());

    var missingKey = newPendingJob();
    missingKey.setParams(Map.of("other-key", "other-value"));
    missingKey = persist(missingKey);
    store().insertTags(missingKey.getId(), List.of(tag, missingTag));
    assertEquals(
        Map.of("other-key", "other-value"),
        store().findById(missingKey.getId()).orElseThrow().getParams());

    var nullCounts = analyticsStore().countJobsByParamForTag(nullTag, key);
    var missingCounts = analyticsStore().countJobsByParamForTag(missingTag, key);
    assertEquals(Map.of(), nullCounts, "missing params document cannot provide this value");
    assertEquals(Map.of(), missingCounts, "unrelated params cannot provide this value");
    var counts = analyticsStore().countJobsByParamForTag(tag, key);
    assertEquals(1L, counts.get(atLimit), "count for the stored 4,000-character value");
    assertEquals(
        2L, counts.get(overLimit), "combined count for the repeated 4,001-character value");
    assertEquals(1L, counts.get(distinctOverLimit), "distinct long value with the same prefix");
    assertEquals(3, counts.size());
  }

  @Test
  void countJobsByParamForTag_treatsQuoteAndBackslashAsLiteralKeyCharacters() {
    String key = "probe.''\\\"name";
    var job = newPendingJob();
    job.setParams(Map.of(key, "matching-value", "probe", "unrelated-value"));
    job = persist(job);
    store().insertTags(job.getId(), List.of("tagged-param-literal-key"));
    assertEquals(
        Map.of("matching-value", 1L),
        analyticsStore().countJobsByParamForTag("tagged-param-literal-key", key));
  }

  @Test
  void countJobsByStatusForTag_groupsOnlyTaggedJobs() {
    var pending = newPendingJob();
    pending.setStatus(JobStatus.PENDING);
    pending = persist(pending);
    store().insertTags(pending.getId(), List.of("run-tag"));

    var running = newPendingJob();
    running.setStatus(JobStatus.RUNNING);
    running = persist(running);
    store().insertTags(running.getId(), List.of("run-tag"));

    var secondRunning = newPendingJob();
    secondRunning.setStatus(JobStatus.RUNNING);
    secondRunning = persist(secondRunning);
    store().insertTags(secondRunning.getId(), List.of("run-tag"));

    var otherTag = newPendingJob();
    otherTag.setStatus(JobStatus.FAILED);
    otherTag = persist(otherTag);
    store().insertTags(otherTag.getId(), List.of("other-tag"));

    Map<JobStatus, Long> counts = analyticsStore().countJobsByStatusForTag("run-tag");

    assertEquals(Map.of(JobStatus.PENDING, 1L, JobStatus.RUNNING, 2L), counts);
  }

  @Test
  void countJobsByExecutionNodeForTag_groupsOnlyTaggedJobsWithNodes() {
    var first = newPendingJob();
    first.setPickedBy("node-a");
    first = persist(first);
    store().insertTags(first.getId(), List.of("run-tag"));

    var second = newPendingJob();
    second.setPickedBy("node-a");
    second = persist(second);
    store().insertTags(second.getId(), List.of("run-tag"));

    var third = newPendingJob();
    third.setPickedBy("node-b");
    third = persist(third);
    store().insertTags(third.getId(), List.of("run-tag"));

    var unassigned = newPendingJob();
    unassigned = persist(unassigned);
    store().insertTags(unassigned.getId(), List.of("run-tag"));

    var otherTag = newPendingJob();
    otherTag.setPickedBy("node-c");
    otherTag = persist(otherTag);
    store().insertTags(otherTag.getId(), List.of("other-tag"));

    Map<String, Long> counts = analyticsStore().countJobsByExecutionNodeForTag("run-tag");

    assertEquals(Map.of("node-a", 2L, "node-b", 1L), counts);
  }

  @Test
  void getQueueWaitTimePercentile_outOfRange_throws() {
    // Every store rejects NaN and out-of-[0,1] percentiles identically rather than clamping or
    // forwarding the value to the backend.
    for (double percentile : new double[] {Double.NaN, -0.1, 1.5}) {
      assertThrows(
          IllegalArgumentException.class,
          () -> analyticsStore().getQueueWaitTimePercentile(percentile, Instant.EPOCH));
    }
  }

  @Test
  void getQueueWaitTimePercentile_noData_returnsZero() {
    assertEquals(
        0L,
        analyticsStore().getQueueWaitTimePercentile(0.95, Instant.EPOCH),
        "no succeeded jobs yields 0");

    persistSucceededJobWithQueueWait(40L);
    assertEquals(
        0L,
        analyticsStore().getQueueWaitTimePercentile(0.95, Instant.now().plusSeconds(3600)),
        "an empty window yields 0");
  }

  @Test
  void getQueueWaitTimePercentile_discreteNearestRank_returnsObservedValue() {
    // Four SUCCEEDED jobs with queue_wait_ms 10, 20, 30, 40. Discrete nearest-rank
    // (PERCENTILE_DISC)
    // returns an actually-observed value, identical on every store. The p50 assertion is the
    // discriminator: discrete returns 20, an interpolated percentile would return 25.
    Instant since = Instant.now().minusSeconds(60);
    for (long queueWaitMs : new long[] {10L, 20L, 30L, 40L}) {
      persistSucceededJobWithQueueWait(queueWaitMs);
    }

    assertEquals(
        10L,
        analyticsStore().getQueueWaitTimePercentile(0.0, since),
        "p0 is the minimum observation");
    assertEquals(
        20L,
        analyticsStore().getQueueWaitTimePercentile(0.5, since),
        "discrete p50 returns an observed value (20), not the interpolated 25");
    assertEquals(
        40L,
        analyticsStore().getQueueWaitTimePercentile(1.0, since),
        "p100 is the maximum observation");
  }

  @Test
  void getQueueWaitTimePercentile_leavesOutJobsThatSucceededBeforeTheWindow()
      throws InterruptedException {
    JobEntity earlier = persistSucceededJobWithQueueWait(60_000L);
    // The store stamps the finish time, so leave a gap that every timestamp precision can show.
    Thread.sleep(50);
    JobEntity recent = persistSucceededJobWithQueueWait(10L);

    assertEquals(
        10L,
        analyticsStore().getQueueWaitTimePercentile(1.0, recent.getUpdatedAt()),
        "only the job that succeeded in the window");
    assertEquals(
        60_000L,
        analyticsStore().getQueueWaitTimePercentile(1.0, earlier.getUpdatedAt()),
        "the window includes its first moment");
  }

  @Test
  void getQueueWaitTimePercentile_leavesOutJobsWithoutARecordedWait() {
    Instant since = Instant.now().minusSeconds(60);
    persistSucceededJobWithQueueWait(null);
    persistSucceededJobWithQueueWait(null);
    assertEquals(
        0L, analyticsStore().getQueueWaitTimePercentile(0.95, since), "no recorded wait yields 0");

    persistSucceededJobWithQueueWait(40L);
    assertEquals(
        40L,
        analyticsStore().getQueueWaitTimePercentile(0.0, since),
        "a missing wait does not count as 0");
    assertEquals(40L, analyticsStore().getQueueWaitTimePercentile(1.0, since));
  }

  @Test
  void processingTimeAverageRetainsFractionalMilliseconds() {
    Instant since = Instant.now().minusSeconds(60);
    for (long duration : new long[] {1L, 2L}) {
      var saved = persist(newPendingJob());
      store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
      Instant end = Instant.now();
      store()
          .markJobSucceeded(
              saved.getId(), null, null, end.minusMillis(duration), end, duration, 0L);
      assertEquals(
          duration, store().findById(saved.getId()).orElseThrow().getExecutionDurationMs());
    }

    assertEquals(1.5, analyticsStore().getAverageProcessingTime(since));
  }

  @Test
  void batchSizeAverageRetainsFractionalItems() {
    Instant since = Instant.now().minusSeconds(60);
    for (int items : new int[] {1, 2}) {
      var parent = persist(newBatchParentJob());
      BatchEntity batch = new BatchEntity();
      batch.setId(parent.getId());
      batch.setTotalItems(items);
      batchStore().saveBatch(batch);
      assertEquals(items, batchStore().findBatchById(parent.getId()).orElseThrow().getTotalItems());
    }

    assertEquals(1.5, analyticsStore().getAverageBatchSize(since));
  }

  @Test
  void batchSizeAverageLeavesOutOpenBatches() {
    Instant since = Instant.now().minusSeconds(60);
    persistBatch(persist(newBatchParentJob()).getId(), 4);
    persistBatch(persist(newBatchParentJob()).getId(), BatchEntity.OPEN_TOTAL_ITEMS);
    persistBatch(persist(newBatchParentJob()).getId(), BatchEntity.ABANDONED_TOTAL_ITEMS);

    assertEquals(4.0, analyticsStore().getAverageBatchSize(since));
  }

  private void persistPendingAt(JobExecutionType jobType, Instant scheduledTime) {
    var job = jobType == JobExecutionType.BATCH_PARENT ? newBatchParentJob() : newPendingJob();
    job.setJobType(jobType);
    job.setScheduledTime(scheduledTime);
    persist(job);
  }

  private JobEntity persistSucceededJobWithQueueWait(Long queueWaitMs) {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store()
        .markJobSucceeded(saved.getId(), null, null, Instant.now(), Instant.now(), 0L, queueWaitMs);
    JobEntity succeeded = store().findById(saved.getId()).orElseThrow();
    assertEquals(queueWaitMs, succeeded.getQueueWaitMs());
    return succeeded;
  }
}
