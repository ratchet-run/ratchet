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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RatchetOptions;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.tck.util.ConcurrentTestRunner;

/** Base contract tests for {@code JobClaimStore}. */
public abstract class AbstractJobClaimStoreContract implements JobStoreContractFixture {

  private static Instant oldEnoughForLowestToBeatCritical() {
    int boostInterval = RatchetOptions.defaults().store().priorityBoostIntervalMinutes();
    assumeTrue(boostInterval > 0, "priority boosting is disabled");
    return Instant.now()
        .minus(
            Duration.ofMinutes((long) boostInterval * (JobPriority.CRITICAL.persistedCode() + 1L)))
        .minusSeconds(1);
  }

  @BeforeEach
  @AfterEach
  void cleanupClaimFixture() {
    cleanupStore();
  }

  @Test
  void currentClaimReadsPendingAndMissingJobs() {
    var job = persist(newPendingJob());
    assertEquals(
        new ClaimState(JobStatus.PENDING, 0, job.getAttempts()),
        store().currentClaim(job.getId()).orElseThrow());
    assertTrue(store().currentClaim(UUID.randomUUID()).isEmpty());
  }

  @Test
  void currentClaimReadsRunningAndReleaseWithoutAdvancingSequence() {
    UUID id = persist(newPendingJob()).getId();
    var claim = store().claimNextBatch(1, "node-1").get(0);
    long seq = claim.getClaimSeq();
    assertTrue(seq >= 1);
    assertEquals(
        new ClaimState(JobStatus.RUNNING, seq, claim.getAttempts()),
        store().currentClaim(id).orElseThrow());
    assertTrue(store().resetRunningJob(id, "node-1", seq));
    assertEquals(
        new ClaimState(JobStatus.PENDING, seq, claim.getAttempts()),
        store().currentClaim(id).orElseThrow());
    store().claimNextBatch(1, "node-1");
    assertTrue(store().currentClaim(id).orElseThrow().claimSeq() > seq);
  }

  @Test
  void currentClaimReadsWaitingJob() {
    var waiting = newPendingJob();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey("current-claim-waiting");
    waiting.setSignalTimeout(Instant.now().plusSeconds(600));
    var saved = persist(waiting);
    assertEquals(
        new ClaimState(JobStatus.WAITING, 0, saved.getAttempts()),
        store().currentClaim(saved.getId()).orElseThrow());
  }

  private JobClaimDto claimWithStoredAttempts() {
    JobEntity pending = newPendingJob();
    pending.setAttempts(2);
    pending.setMaxRetries(5);
    UUID id = persist(pending).getId();
    JobClaimDto claim =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    assertEquals(id, claim.id());
    return claim;
  }

  @Test
  void currentClaimReportsStoredAttemptsAfterClaim() {
    JobClaimDto claim = claimWithStoredAttempts();
    assertEquals(2, claim.attempts());
    assertEquals(
        new ClaimState(JobStatus.RUNNING, claim.claimSeq(), claim.attempts()),
        store().currentClaim(claim.id()).orElseThrow());
    assertEquals(
        store().findById(claim.id()).orElseThrow().getAttempts(),
        store().currentClaim(claim.id()).orElseThrow().attempts());
  }

  @Test
  void currentClaimReportsChargedAttemptsUnderTheSameClaim() {
    JobClaimDto claim = claimWithStoredAttempts();
    int charged = store().incrementRetryAttempt(claim.id(), claim.claimSeq(), claim.attempts());
    assertEquals(claim.attempts() + 1, charged);
    assertEquals(
        new ClaimState(JobStatus.RUNNING, claim.claimSeq(), charged),
        store().currentClaim(claim.id()).orElseThrow());
  }

  @Test
  void currentClaimReportsChargedAttemptsAfterReschedule() {
    JobClaimDto claim = claimWithStoredAttempts();
    int charged = store().incrementRetryAttempt(claim.id(), claim.claimSeq(), claim.attempts());
    assertEquals(claim.attempts() + 1, charged);
    assertTrue(
        store()
            .scheduleJobRetry(
                claim.id(), "retry", Instant.now().minusSeconds(1), charged, claim.claimSeq()));
    assertEquals(
        new ClaimState(JobStatus.PENDING, claim.claimSeq(), charged),
        store().currentClaim(claim.id()).orElseThrow());
  }

  @Test
  void currentClaimKeepsChargedAttemptsWhenReclaimed() {
    JobClaimDto claim = claimWithStoredAttempts();
    int charged = store().incrementRetryAttempt(claim.id(), claim.claimSeq(), claim.attempts());
    assertEquals(claim.attempts() + 1, charged);
    assertTrue(
        store()
            .scheduleJobRetry(
                claim.id(), "retry", Instant.now().minusSeconds(1), charged, claim.claimSeq()));
    JobClaimDto reclaimed =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-2").get(0);
    assertEquals(claim.id(), reclaimed.id());
    assertEquals(claim.claimSeq() + 1, reclaimed.claimSeq());
    assertEquals(charged, reclaimed.attempts());
    assertEquals(
        new ClaimState(JobStatus.RUNNING, claim.claimSeq() + 1, charged),
        store().currentClaim(claim.id()).orElseThrow());
  }

  @Test
  void currentClaimIsEmptyForTerminalJobs() {
    UUID succeeded = persist(newPendingJob()).getId();
    store().claimNextBatch(1, "node-1");
    assertTrue(
        store().markJobSucceededMinimal(succeeded, Instant.now(), Instant.now(), 0L, 0L),
        "markJobSucceededMinimal precondition");
    assertTrue(store().currentClaim(succeeded).isEmpty(), "SUCCEEDED");

    UUID canceled = persist(newPendingJob()).getId();
    store().claimNextBatch(1, "node-1");
    assertTrue(
        store().compareAndSwapStatus(canceled, JobStatus.RUNNING, JobStatus.CANCELED, null),
        "cancel precondition");
    assertTrue(store().currentClaim(canceled).isEmpty(), "CANCELED");

    UUID failed = persist(newPendingJob()).getId();
    store().claimNextBatch(1, "node-1");
    assertTrue(
        store().markJobFailedTerminal(failed, "boom", 1, null),
        "markJobFailedTerminal precondition");
    assertTrue(store().currentClaim(failed).isEmpty(), "FAILED");
  }

  @Test
  void currentClaimAdvancesAfterFailedReset() {
    UUID id = persist(newPendingJob()).getId();
    store().claimNextBatch(1, "node-1");
    long first = store().currentClaim(id).orElseThrow().claimSeq();
    assertTrue(store().compareAndSwapStatus(id, JobStatus.RUNNING, JobStatus.FAILED, "boom"));
    assertTrue(store().currentClaim(id).isEmpty());
    assertTrue(store().resetFailedToPending(id));
    store().claimNextBatch(1, "node-1");
    assertTrue(store().currentClaim(id).orElseThrow().claimSeq() > first);
  }

  @Test
  void savingLowerSequencePreservesCurrentClaim() {
    var saved = persist(newPendingJob());
    var stale = store().findById(saved.getId()).orElseThrow();
    store().claimNextBatch(1, "node-1");
    ClaimState before = store().currentClaim(saved.getId()).orElseThrow();
    var current = store().findById(saved.getId()).orElseThrow();
    assertEquals(current.getAttempts(), before.attempts());
    stale.setVersion(current.getVersion());
    stale.setStatus(JobStatus.RUNNING);
    stale.setPickedBy(current.getPickedBy());
    stale.setPickedAt(current.getPickedAt());
    stale.setExecutionStartTime(current.getExecutionStartTime());
    stale.setClaimSeq(0L);
    store().save(stale);
    assertEquals(before, store().currentClaim(saved.getId()).orElseThrow());
  }

  @Test
  void claimNextBatch_claimsPendingJobs() {
    persist(newPendingJob());
    persist(newPendingJob());

    var claimed = store().claimNextBatch(10, "node-1");

    assertEquals(2, claimed.size(), "claimNextBatch should return both pending jobs");
    for (var job : claimed) {
      assertEquals(JobStatus.RUNNING, job.getStatus(), "Claimed job should be RUNNING");
      assertEquals("node-1", job.getPickedBy(), "Claimed job should record the claiming node");
    }
  }

  @Test
  void claimNextBatch_recordsExecutionStartTimeAtClaim() {
    JobEntity pending = persist(newPendingJob());

    List<JobEntity> claimed = store().claimNextBatch(10, "node-1");

    assertEquals(1, claimed.size());
    JobEntity job = claimed.get(0);
    assertEquals(pending.getId(), job.getId());
    assertNotNull(job.getExecutionStartTime());
    assertEquals(job.getPickedAt(), job.getExecutionStartTime());

    JobEntity reloaded = store().findById(pending.getId()).orElseThrow();
    assertNotNull(reloaded.getExecutionStartTime());
    assertEquals(reloaded.getPickedAt(), reloaded.getExecutionStartTime());
  }

  @Test
  void claimNextBatchOptimized_recordsExecutionStartTimeAtClaim() {
    JobEntity pending = persist(newPendingJob());

    List<JobClaimDto> claimed =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-1");

    assertEquals(1, claimed.size());
    assertEquals(pending.getId(), claimed.get(0).id());
    JobEntity reloaded = store().findById(pending.getId()).orElseThrow();
    assertNotNull(reloaded.getExecutionStartTime());
    assertEquals(reloaded.getPickedAt(), reloaded.getExecutionStartTime());
  }

  @Test
  void executionStartTime_clearedByFailedResetAndRewrittenOnReclaim() {
    UUID id = persist(newPendingJob()).getId();
    assertEquals(1, store().claimNextBatch(10, "node-1").size());
    assertNotNull(store().findById(id).orElseThrow().getExecutionStartTime());

    assertTrue(store().compareAndSwapStatus(id, JobStatus.RUNNING, JobStatus.FAILED, "boom"));
    assertTrue(store().resetFailedToPending(id));
    assertNull(store().findById(id).orElseThrow().getExecutionStartTime());

    assertEquals(1, store().claimNextBatch(10, "node-1").size());
    JobEntity reloaded = store().findById(id).orElseThrow();
    assertNotNull(reloaded.getExecutionStartTime());
    assertEquals(reloaded.getPickedAt(), reloaded.getExecutionStartTime());
  }

  @Test
  void executionStartTime_rewrittenOnReclaimAfterAutomaticRetry() {
    UUID id = persist(newPendingJob()).getId();
    assertEquals(1, store().claimNextBatch(10, "node-1").size());
    Instant firstPickedAt = store().findById(id).orElseThrow().getPickedAt();
    assertNotNull(firstPickedAt);

    assertTrue(store().scheduleJobRetry(id, "transient", Instant.now().minusSeconds(1), 1, null));
    assertEquals(1, store().claimNextBatch(10, "node-1").size());

    JobEntity reloaded = store().findById(id).orElseThrow();
    assertNotNull(reloaded.getExecutionStartTime());
    assertEquals(reloaded.getPickedAt(), reloaded.getExecutionStartTime());
    assertFalse(reloaded.getPickedAt().isBefore(firstPickedAt));
  }

  @Test
  void claimNextBatch_respectsLimit() {
    persist(newPendingJob());
    persist(newPendingJob());
    persist(newPendingJob());

    var claimed = store().claimNextBatch(2, "node-1");

    assertEquals(2, claimed.size(), "claimNextBatch should respect the limit parameter");
  }

  @Test
  void claimNextBatch_skipsAlreadyClaimedJobs() {
    persist(newPendingJob());
    persist(newPendingJob());

    store().claimNextBatch(10, "node-1");
    var secondClaim = store().claimNextBatch(10, "node-2");

    assertTrue(secondClaim.isEmpty(), "Second claim should return empty when all jobs are taken");
  }

  @Test
  void claimNextBatch_emptyStore_returnsEmptyList() {
    var claimed = store().claimNextBatch(10, "node-1");

    assertTrue(claimed.isEmpty(), "claimNextBatch on empty store should return empty list");
  }

  @Test
  void claimNextBatch_skipsFutureScheduledJobs() {
    JobEntity due = newPendingJob();
    due.setScheduledTime(Instant.now().minusSeconds(1));
    due = persist(due);

    JobEntity future = newPendingJob();
    future.setScheduledTime(Instant.now().plus(Duration.ofHours(1)));
    persist(future);

    List<JobEntity> claimed = store().claimNextBatch(10, "node-1");

    assertEquals(1, claimed.size(), "only the due job is claimable");
    assertEquals(
        due.getId(),
        claimed.get(0).getId(),
        "a job scheduled in the future must not be claimed before its scheduled time");
  }

  @Test
  void claimNextBatchOptimized_skipsFutureScheduledJobs() {
    JobEntity due = newPendingJob();
    due.setScheduledTime(Instant.now().minusSeconds(1));
    due = persist(due);

    JobEntity future = newPendingJob();
    future.setScheduledTime(Instant.now().plus(Duration.ofHours(1)));
    persist(future);

    List<JobClaimDto> claims =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-1");

    assertEquals(1, claims.size(), "only the due job is claimable");
    assertEquals(
        due.getId(),
        claims.get(0).id(),
        "a job scheduled in the future must not be claimed before its scheduled time");
  }

  @Test
  void claimNextBatchOptimized_usesAgeBoostedEffectivePriority() {
    JobEntity oldLow = newPendingJob();
    oldLow.setPriority(JobPriority.LOWEST);
    oldLow.setScheduledTime(oldEnoughForLowestToBeatCritical());
    oldLow = persist(oldLow);

    JobEntity freshCritical = newPendingJob();
    freshCritical.setPriority(JobPriority.CRITICAL);
    freshCritical.setScheduledTime(Instant.now().minusSeconds(1));
    persist(freshCritical);

    List<JobClaimDto> claims =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1");

    assertEquals(1, claims.size(), "optimized claim should return the requested job");
    assertEquals(
        oldLow.getId(),
        claims.get(0).id(),
        "age-boosted LOWEST job should outrank a fresh CRITICAL job");
  }

  @Test
  void claimNextBatchOptimized_returnsBatchInPriorityOrder() {
    Instant due = Instant.now().minusSeconds(5);

    JobEntity low = newPendingJob();
    low.setPriority(JobPriority.LOW);
    low.setScheduledTime(due);
    low = persist(low);

    JobEntity high = newPendingJob();
    high.setPriority(JobPriority.HIGH);
    high.setScheduledTime(due);
    high = persist(high);

    List<JobClaimDto> claims = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node");

    assertEquals(
        List.of(high.getId(), low.getId()),
        claims.stream().map(JobClaimDto::id).toList(),
        "optimized claim should return jobs in effective-priority order even when the batch fits"
            + " within the limit");
  }

  @Test
  void claimNextBatch_returnsBatchInPriorityOrder() {
    Instant due = Instant.now().minusSeconds(5);

    JobEntity low = newPendingJob();
    low.setPriority(JobPriority.LOW);
    low.setScheduledTime(due);
    low = persist(low);

    JobEntity high = newPendingJob();
    high.setPriority(JobPriority.HIGH);
    high.setScheduledTime(due);
    high = persist(high);

    List<JobEntity> claimed = store().claimNextBatch(10, "node");

    assertEquals(
        List.of(high.getId(), low.getId()),
        claimed.stream().map(JobEntity::getId).toList(),
        "claimNextBatch should return jobs in effective-priority order even when the batch fits"
            + " within the limit");
  }

  @Test
  void claimNextBatch_skipsNonPendingJobs() {
    var running = persist(newPendingJob());
    store().compareAndSwapStatus(running.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    var canceled = persist(newPendingJob());
    store().compareAndSwapStatus(canceled.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store().compareAndSwapStatus(canceled.getId(), JobStatus.RUNNING, JobStatus.CANCELED, null);

    var claimed = store().claimNextBatch(10, "node-1");

    assertTrue(claimed.isEmpty(), "claimNextBatch should skip non-PENDING jobs");
  }

  @Test
  void claimNextBatch_setsPickedByAndPickedAt() {
    persist(newPendingJob());

    var claimed = store().claimNextBatch(10, "node-1");

    assertEquals(1, claimed.size());
    JobEntity job = claimed.get(0);
    assertEquals("node-1", job.getPickedBy(), "Claimed job should record the claiming node");
    assertNotNull(job.getPickedAt(), "Claimed job should have a non-null pickedAt timestamp");
  }

  @Test
  void claimNextBatch_concurrent_noDuplicateClaims() {
    int jobCount = 10;
    for (int i = 0; i < jobCount; i++) {
      persist(newPendingJob());
    }

    Set<UUID> allClaimedIds = ConcurrentHashMap.newKeySet();
    Set<UUID> duplicates = ConcurrentHashMap.newKeySet();

    List<Throwable> failures =
        ConcurrentTestRunner.runAll(
            Duration.ofSeconds(10),
            () -> {
              for (JobEntity job : store().claimNextBatch(jobCount, "node-A")) {
                if (!allClaimedIds.add(job.getId())) {
                  duplicates.add(job.getId());
                }
              }
            },
            () -> {
              for (JobEntity job : store().claimNextBatch(jobCount, "node-B")) {
                if (!allClaimedIds.add(job.getId())) {
                  duplicates.add(job.getId());
                }
              }
            },
            () -> {
              for (JobEntity job : store().claimNextBatch(jobCount, "node-C")) {
                if (!allClaimedIds.add(job.getId())) {
                  duplicates.add(job.getId());
                }
              }
            });

    long errorCount = failures.stream().filter(t -> t != null).count();
    assertEquals(0L, errorCount, "no thread should fail; got " + failures);
    assertTrue(duplicates.isEmpty(), "no job should be claimed by multiple nodes: " + duplicates);
    assertEquals(jobCount, allClaimedIds.size(), "all jobs should be claimed exactly once");
  }

  @Test
  void claimNextBatchOptimized_filtersByRequestedExecutionType() {
    persist(newPendingJob());

    JobEntity batchChild = newPendingJob();
    batchChild.setJobType(JobExecutionType.BATCH_CHILD);
    persist(batchChild);

    List<JobClaimDto> claims =
        store().claimNextBatchOptimized(JobExecutionType.BATCH_CHILD, 10, "node-1");

    assertEquals(1, claims.size(), "optimized claim should only return the requested job type");
    assertEquals(JobExecutionType.BATCH_CHILD, claims.get(0).jobType());
  }

  @Test
  void claimNextBatchOptimized_roundTripsBatchParentId() {
    JobEntity parent = persist(newPendingJob());
    JobEntity batchChild = newPendingJob();
    batchChild.setJobType(JobExecutionType.BATCH_CHILD);
    batchChild.setDependsOn(parent.getId());
    persist(batchChild);

    List<JobClaimDto> claims =
        store().claimNextBatchOptimized(JobExecutionType.BATCH_CHILD, 10, "node-1");

    assertEquals(1, claims.size());
    assertEquals(
        parent.getId(),
        claims.get(0).dependsOn(),
        "claim projection must retain the batch parent for pre-hydration failure handling");
  }

  @Test
  void claimNextBatchOptimized_withRequireTags_onlyClaimsMatchingJobs() {
    var tagged = persist(newPendingJob("gpu"));
    persist(newPendingJob());

    NodeTagFilter filter = new NodeTagFilter(List.of(" GPU "), List.of());
    List<JobClaimDto> claimed =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-req", filter);

    assertEquals(List.of(tagged.getId()), claimed.stream().map(JobClaimDto::id).toList());
  }

  @Test
  void claimNextBatchOptimized_withExcludeTags_skipsExcludedJobs() {
    persist(newPendingJob("gpu"));
    var untagged = persist(newPendingJob());

    NodeTagFilter filter = new NodeTagFilter(List.of(), List.of(" GPU "));
    List<JobClaimDto> claimed =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-exc", filter);

    assertEquals(List.of(untagged.getId()), claimed.stream().map(JobClaimDto::id).toList());
  }

  @Test
  void claimNextBatchOptimized_withBothFilters_appliesBoth() {
    persist(newPendingJob("gpu"));
    persist(newPendingJob("batch"));
    persist(newPendingJob("gpu", "batch"));
    persist(newPendingJob());

    NodeTagFilter filter = new NodeTagFilter(List.of("gpu"), List.of("batch"));
    List<JobClaimDto> claimed =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-both", filter);

    assertEquals(1, claimed.size(), "only job tagged gpu-but-not-batch should be claimed");
  }

  @Test
  void claimNextBatchOptimized_withNoneFilter_claimsAll() {
    persist(newPendingJob("gpu"));
    persist(newPendingJob("cpu"));

    List<JobClaimDto> claimed =
        store()
            .claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-all", NodeTagFilter.NONE);

    assertEquals(2, claimed.size(), "NodeTagFilter.NONE should claim all pending jobs");
  }

  @Test
  void claimNextBatch_withRequireTags_onlyClaimsMatchingJobs() {
    persist(newPendingJob("gpu"));
    persist(newPendingJob());

    NodeTagFilter filter = new NodeTagFilter(List.of("gpu"), List.of());
    List<JobEntity> claimed = store().claimNextBatch(10, "node-nb-req", filter);

    assertEquals(1, claimed.size(), "claimNextBatch requireTags should only claim matching job");
  }

  @Test
  void liveAndTerminalReadsRetainExplicitExecutionTarget() {
    JobEntity targeted = newPendingJob();
    targeted.setExecutionTarget(ExecutorTargets.VIRTUAL);
    UUID id = persist(targeted).getId();
    assertEquals(ExecutorTargets.VIRTUAL, store().findById(id).orElseThrow().getExecutionTarget());

    var claimed = store().claimNextBatch(1, "target-worker");
    assertEquals(id, claimed.get(0).getId());
    assertEquals(ExecutorTargets.VIRTUAL, claimed.get(0).getExecutionTarget());
    assertTrue(store().markJobFailedTerminal(id, "failed", 1, null));
    assertEquals(
        ExecutorTargets.VIRTUAL, store().findByIdLatest(id).orElseThrow().getExecutionTarget());

    UUID untargeted = persist(newPendingJob()).getId();
    assertNull(store().findById(untargeted).orElseThrow().getExecutionTarget());
  }

  @Test
  void claimNextBatchOptimized_roundTripsExecutionTarget() {
    JobEntity targeted = newPendingJob();
    targeted.setExecutionTarget(ExecutorTargets.VIRTUAL);
    persist(targeted);

    List<JobClaimDto> claims =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-1");

    assertEquals(1, claims.size());
    assertEquals(
        ExecutorTargets.VIRTUAL,
        claims.get(0).executionTarget(),
        "claim projection should carry the persisted execution_target");
  }

  @Test
  void claimNextBatchOptimized_withExecutionTargetFilter_claimsExplicitTargetsAndNulls() {
    JobEntity platform = newPendingJob();
    platform.setExecutionTarget(ExecutorTargets.PLATFORM);
    UUID platformId = persist(platform).getId();

    JobEntity virtual = newPendingJob();
    virtual.setExecutionTarget(ExecutorTargets.VIRTUAL);
    virtual = persist(virtual);

    JobEntity inherited = persist(newPendingJob());

    List<JobClaimDto> claims =
        store()
            .claimNextBatchOptimized(
                JobExecutionType.SINGLE,
                10,
                "node-target",
                NodeTagFilter.NONE,
                ExecutionTargetFilter.matching(List.of(ExecutorTargets.VIRTUAL), true));

    Set<UUID> claimedIds = claims.stream().map(JobClaimDto::id).collect(Collectors.toSet());
    assertEquals(Set.of(virtual.getId(), inherited.getId()), claimedIds);
    assertTrue(
        claims.stream().noneMatch(claim -> platformId.equals(claim.id())),
        "platform-targeted job should remain unclaimed by virtual/default filter");
  }

  @Test
  void claimNextBatchOptimized_withExecutionTargetExclusionFilter_claimsFallbackTargets() {
    JobEntity platform = newPendingJob();
    platform.setExecutionTarget(ExecutorTargets.PLATFORM);
    platform = persist(platform);

    JobEntity virtual = newPendingJob();
    virtual.setExecutionTarget(ExecutorTargets.VIRTUAL);
    UUID virtualId = persist(virtual).getId();

    JobEntity unknown = newPendingJob();
    unknown.setExecutionTarget("unknown");
    unknown = persist(unknown);

    JobEntity inherited = persist(newPendingJob());

    List<JobClaimDto> claims =
        store()
            .claimNextBatchOptimized(
                JobExecutionType.SINGLE,
                10,
                "node-target",
                NodeTagFilter.NONE,
                ExecutionTargetFilter.excluding(List.of(ExecutorTargets.VIRTUAL), true));

    Set<UUID> claimedIds = claims.stream().map(JobClaimDto::id).collect(Collectors.toSet());
    assertEquals(Set.of(platform.getId(), unknown.getId(), inherited.getId()), claimedIds);
    assertTrue(
        claims.stream().noneMatch(claim -> virtualId.equals(claim.id())),
        "virtual-targeted job should remain unclaimed by platform/fallback filter");
  }

  @Test
  void executionTargetAllowlistDoesNotClaimPaddedStoredAlias() {
    JobEntity canonical = newPendingJob();
    canonical.setExecutionTarget(ExecutorTargets.VIRTUAL);
    UUID canonicalId = persist(canonical).getId();

    JobEntity padded = newPendingJob();
    padded.restoreExecutionTarget(ExecutorTargets.VIRTUAL + " ");
    UUID paddedId = persist(padded).getId();
    assertEquals(
        ExecutorTargets.VIRTUAL + " ",
        store().findById(paddedId).orElseThrow().getExecutionTarget());

    List<JobClaimDto> claims =
        store()
            .claimNextBatchOptimized(
                JobExecutionType.SINGLE,
                10,
                "target-worker",
                NodeTagFilter.NONE,
                ExecutionTargetFilter.matching(List.of(ExecutorTargets.VIRTUAL + " "), false));

    assertEquals(List.of(canonicalId), claims.stream().map(JobClaimDto::id).toList());
    assertEquals(JobStatus.PENDING, store().getJobStatus(paddedId));
  }

  @Test
  void executionTargetExclusionClaimsDistinctPaddedTargetAndDefault() {
    JobEntity canonical = newPendingJob();
    canonical.setExecutionTarget(ExecutorTargets.VIRTUAL);
    UUID canonicalId = persist(canonical).getId();

    JobEntity padded = newPendingJob();
    padded.restoreExecutionTarget(ExecutorTargets.VIRTUAL + " ");
    UUID paddedId = persist(padded).getId();
    UUID defaultId = persist(newPendingJob()).getId();

    List<JobClaimDto> claims =
        store()
            .claimNextBatchOptimized(
                JobExecutionType.SINGLE,
                10,
                "target-worker",
                NodeTagFilter.NONE,
                ExecutionTargetFilter.excluding(List.of(ExecutorTargets.VIRTUAL), true));

    Set<UUID> claimedIds = claims.stream().map(JobClaimDto::id).collect(Collectors.toSet());
    assertEquals(Set.of(paddedId, defaultId), claimedIds);
    assertEquals(JobStatus.PENDING, store().getJobStatus(canonicalId));
  }

  @Test
  void claimNextBatchOptimized_nullExecutionTarget_claimsBackAsNull() {
    persist(newPendingJob());

    List<JobClaimDto> claims =
        store().claimNextBatchOptimized(JobExecutionType.SINGLE, 10, "node-1");

    assertEquals(1, claims.size());
    assertNull(
        claims.get(0).executionTarget(),
        "a job with no execution target should claim back as null (inherit)");
  }

  @Test
  void claimSequenceAdvancesOnRecoveryIncludingSameNode() {
    var pending = persist(newPendingJob());
    Long stored = store().findById(pending.getId()).orElseThrow().getClaimSeq();
    var first = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    assertEquals((stored == null ? 0L : stored) + 1, first.claimSeq());
    assertEquals(
        first.claimSeq(),
        store().findById(pending.getId()).orElseThrow().getClaimSeq().longValue());
    assertEquals(1, store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500).reset());
    var sameNode = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-1").get(0);
    assertTrue(sameNode.claimSeq() > first.claimSeq());
    assertEquals(1, store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500).reset());
    var otherNode = store().claimNextBatchOptimized(JobExecutionType.SINGLE, 1, "node-2").get(0);
    assertTrue(otherNode.claimSeq() > sameNode.claimSeq());
  }

  @Test
  void claimRejectsStaleSave() {
    JobEntity job = persist(newPendingJob());
    JobEntity stale = store().findById(job.getId()).orElseThrow();
    List<JobEntity> claimed = store().claimNextBatch(1, "node-a");
    assertEquals(1, claimed.size());
    assertEquals(job.getId(), claimed.get(0).getId());
    assertStaleSaveRejected(stale);
    JobEntity after = store().findById(job.getId()).orElseThrow();
    assertEquals(JobStatus.RUNNING, after.getStatus());
    assertEquals("node-a", after.getPickedBy());
  }
}
