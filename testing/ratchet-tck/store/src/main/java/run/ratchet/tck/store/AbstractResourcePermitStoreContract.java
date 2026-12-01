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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.store.spi.ResourcePermitStore.AcquireResult.ACQUIRED;
import static run.ratchet.store.spi.ResourcePermitStore.AcquireResult.AT_CAPACITY;
import static run.ratchet.store.spi.ResourcePermitStore.AcquireResult.SUPERSEDED;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.exception.ResourceNotConfiguredException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.ResourceWaiterLease;
import run.ratchet.tck.util.ConcurrentTestRunner;

/**
 * Base contract tests for {@code ResourcePermitStore}.
 *
 * <p>A permit belongs to the claim that took it. Only an attempt whose claim is RUNNING when the
 * store checks it can take one. That check is point in time, so these contracts change the claim
 * only before or after an acquire. An older claim's permit counts against capacity until it is
 * released or cleaned up.
 */
public abstract class AbstractResourcePermitStoreContract implements JobStoreContractFixture {

  @BeforeEach
  @AfterEach
  void cleanupResourcePermitFixture() {
    cleanupStore();
  }

  @Test
  void configureAndAcquirePermit_succeeds() {
    resourcePermitStore().configureResource("res-1", 2, 1000, "test");
    var job = claimNewJob("res-1", "node-1");

    assertEquals(
        ACQUIRED,
        acquire("res-1", job, "node-1"),
        "tryAcquirePermit should succeed when capacity is available");
  }

  @Test
  void tryAcquirePermit_fromAnotherNodeIsSuperseded() {
    resourcePermitStore().configureResource("res-owner", 1, 1000, "claim owner");
    var first = claimNewJob("res-owner", "node-1");

    assertEquals(SUPERSEDED, acquire("res-owner", first, "node-2"));
    var second = claimNewJob("res-owner", "node-1");
    assertEquals(ACQUIRED, acquire("res-owner", second, "node-1"));
  }

  @Test
  void tryAcquirePermit_failsAtCapacity() {
    resourcePermitStore().configureResource("res-limited", 1, 1000, "limited resource");
    var firstJob = claimNewJob("res-limited", "node-1");
    var secondJob = claimNewJob("res-limited", "node-1");

    assertEquals(ACQUIRED, acquire("res-limited", firstJob, "node-1"), "First acquire succeeds");
    assertEquals(
        AT_CAPACITY,
        acquire("res-limited", secondJob, "node-1"),
        "Second acquire should fail when resource is at capacity");
  }

  @Test
  void tryAcquirePermit_unconfiguredResource_failsHard() {
    var job = persist(pendingJob("missing-resource"));

    ResourceNotConfiguredException exception =
        assertThrows(
            ResourceNotConfiguredException.class,
            () ->
                resourcePermitStore()
                    .tryAcquirePermit("missing-resource", job.getId(), 0L, "node-1"),
            "Unconfigured resources should fail hard, before the claim check and before capacity");
    assertEquals("missing-resource", exception.resourceName());
  }

  @Test
  void findResourceLimit_returnsTheStoredValues() {
    resourcePermitStore().configureResource("gpu", 2, 1500, "GPU pool");

    assertEquals(
        Optional.of(new ResourceLimit("gpu", 2, Duration.ofMillis(1500), "GPU pool")),
        resourcePermitStore().findResourceLimit("gpu"));
  }

  @Test
  void findResourceLimit_unknownResource_returnsEmpty() {
    resourcePermitStore().configureResource("gpu", 2, 1500, "GPU pool");

    assertEquals(Optional.empty(), resourcePermitStore().findResourceLimit("missing-resource"));
  }

  @Test
  void configureResource_overwritesEveryValueIncludingANullDescription() {
    resourcePermitStore().configureResource("res-overwrite", 1, 1000, "initial");
    resourcePermitStore().configureResource("res-overwrite", 4, 0, null);

    assertEquals(
        Optional.of(new ResourceLimit("res-overwrite", 4, Duration.ZERO, null)),
        resourcePermitStore().findResourceLimit("res-overwrite"));
  }

  @Test
  void listResourceLimits_returnsEveryLimit() {
    assertEquals(List.of(), resourcePermitStore().listResourceLimits());
    resourcePermitStore().configureResource("alpha", 1, 1000, "first");
    resourcePermitStore().configureResource("beta", 3, 250, null);

    // Order is not part of the contract: stores sort names under different collations.
    assertEquals(
        Set.of(
            new ResourceLimit("alpha", 1, Duration.ofMillis(1000), "first"),
            new ResourceLimit("beta", 3, Duration.ofMillis(250), null)),
        Set.copyOf(resourcePermitStore().listResourceLimits()));
  }

  @Test
  void configureResource_lowerLimitKeepsHeldPermitsAndBlocksNewAcquires() {
    resourcePermitStore().configureResource("res-lower", 2, 1000, "lower");
    var first = claimNewJob("res-lower", "node-1");
    var second = claimNewJob("res-lower", "node-1");
    assertEquals(ACQUIRED, acquire("res-lower", first, "node-1"));
    assertEquals(ACQUIRED, acquire("res-lower", second, "node-1"));

    resourcePermitStore().configureResource("res-lower", 1, 1000, "lower");

    var third = claimNewJob("res-lower", "node-1");
    assertEquals(
        AT_CAPACITY,
        acquire("res-lower", third, "node-1"),
        "two held permits exceed the new limit of one");
    release("res-lower", first);
    release("res-lower", second);
  }

  @Test
  void configureResource_raisedLimitAdmitsTheNextAcquire() {
    resourcePermitStore().configureResource("res-raise", 1, 1000, "raise");
    var first = claimNewJob("res-raise", "node-1");
    assertEquals(ACQUIRED, acquire("res-raise", first, "node-1"));

    resourcePermitStore().configureResource("res-raise", 2, 1000, "raise");

    assertEquals(
        ACQUIRED,
        acquire("res-raise", claimNewJob("res-raise", "node-1"), "node-1"),
        "the raised limit has a free slot");
  }

  @Test
  void configureResource_concurrentFirstCreate_allSucceedAndLeaveOneLimit() {
    // Nodes that start together all set the same new limit. Each call is its own transaction, and
    // none may fail because another created the row first.
    // Resolve the capability on the test thread. A worker's skip would surface as a failure.
    ResourcePermitStore permits = resourcePermitStore();
    int threads = 8;
    for (int round = 0; round < 5; round++) {
      String name = "race-" + round;
      Runnable[] tasks = new Runnable[threads];
      for (int i = 0; i < threads; i++) {
        int max = i + 1;
        tasks[i] = () -> permits.configureResource(name, max, 1000, "race");
      }

      List<Throwable> failures = ConcurrentTestRunner.runAll(Duration.ofSeconds(30), tasks);

      for (Throwable failure : failures) {
        if (failure != null) {
          throw new AssertionError("a concurrent first configure of " + name + " failed", failure);
        }
      }
      ResourceLimit limit = permits.findResourceLimit(name).orElseThrow();
      assertTrue(limit.maxConcurrent() >= 1 && limit.maxConcurrent() <= threads, limit::toString);
      assertEquals(
          1,
          permits.listResourceLimits().stream()
              .filter(stored -> stored.resourceName().equals(name))
              .count());
    }
  }

  @Test
  void releasePermit_freesCapacity() {
    resourcePermitStore().configureResource("res-release", 1, 1000, "release test");
    var firstJob = claimNewJob("res-release", "node-1");
    var secondJob = claimNewJob("res-release", "node-1");

    assertEquals(ACQUIRED, acquire("res-release", firstJob, "node-1"));
    release("res-release", firstJob);

    assertEquals(
        ACQUIRED,
        acquire("res-release", secondJob, "node-1"),
        "Acquire should succeed after a permit has been released");
  }

  @Test
  void releaseAllPermits_freesAllForJob() {
    resourcePermitStore().configureResource("res-A", 1, 1000, "resource A");
    resourcePermitStore().configureResource("res-B", 1, 1000, "resource B");
    var job = claimNewJob("res-A", "node-1");

    assertEquals(ACQUIRED, acquire("res-A", job, "node-1"));
    assertEquals(ACQUIRED, acquire("res-B", job, "node-1"));

    resourcePermitStore().releaseAllPermits(job.getId());

    var otherJob = claimNewJob("res-A", "node-1");
    assertEquals(
        ACQUIRED,
        acquire("res-A", otherJob, "node-1"),
        "Resource A should be freed after releaseAllPermits");
    assertEquals(
        ACQUIRED,
        acquire("res-B", otherJob, "node-1"),
        "Resource B should be freed after releaseAllPermits");
  }

  @Test
  void getPermitRetryDelay_returnsConfiguredDelay() {
    resourcePermitStore().configureResource("res-delay", 1, 2500, "delay test");

    int delay = resourcePermitStore().getPermitRetryDelay("res-delay");

    assertEquals(2500, delay, "getPermitRetryDelay should return the configured delay");
  }

  @Test
  void getPermitRetryDelay_unknownResource_returnsDefaultDelay() {
    int delay = resourcePermitStore().getPermitRetryDelay("missing-resource");

    assertEquals(5000, delay, "Unknown resources should use the default retry delay");
  }

  @Test
  void tryAcquirePermit_concurrent_respectsCapacity() {
    int capacity = 3;
    resourcePermitStore().configureResource("res-cap", capacity, 1000, "capacity test");

    AtomicInteger successCount = new AtomicInteger();
    int threadCount = 6;
    Runnable[] tasks = new Runnable[threadCount];
    for (int i = 0; i < threadCount; i++) {
      final String nodeId = "node-" + i;
      final var job = claimNewJob("res-cap", nodeId);
      tasks[i] =
          () -> {
            if (acquire("res-cap", job, nodeId) == ACQUIRED) {
              successCount.incrementAndGet();
            }
          };
    }

    ConcurrentTestRunner.runAll(Duration.ofSeconds(10), tasks);

    assertTrue(
        successCount.get() <= capacity,
        "at most " + capacity + " permits should be acquired; got " + successCount.get());
    assertTrue(successCount.get() >= 1, "at least one permit should be acquired");
  }

  @Test
  void sweepReleasesPermitsOfEndedClaimsOnALiveNode() {
    var permits = resourcePermitStore();
    store().upsertHeartbeat("live", Instant.now());
    for (JobStatus status : List.of(JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.PENDING)) {
      String resource = "ended-" + status.name();
      permits.configureResource(resource, 1, 60_000, null);
      JobEntity owner = claimNewJob(resource, "live");
      assertEquals(ACQUIRED, acquire(resource, owner, "live"));
      JobEntity waiter = claimNewJob(resource, "live");
      assertEquals(AT_CAPACITY, acquire(resource, waiter, "live"));

      if (status == JobStatus.PENDING) {
        assertTrue(
            store()
                .scheduleJobRetry(
                    owner.getId(),
                    "retry later",
                    Instant.now().plusSeconds(600),
                    owner.getAttempts() + 1,
                    owner.getClaimSeq()));
      } else if (status == JobStatus.SUCCEEDED) {
        Instant now = Instant.now();
        assertTrue(store().markJobSucceededMinimal(owner.getId(), now, now, 0L, 0L));
      } else {
        assertTrue(store().markJobFailedTerminal(owner.getId(), "failed", 1, owner.getClaimSeq()));
      }

      // A remote scanner neither reads nor deletes this node's permit. An owner still
      // executing user code keeps it even after its queue claim has ended.
      assertTrue(
          permits.sweepUnownedPermits("other", null, 10, id -> false).freedResources().isEmpty());
      assertTrue(
          permits.sweepUnownedPermits("live", null, 10, id -> true).freedResources().isEmpty());
      assertTrue(permits.wakeWaiters(resource).isEmpty());
      assertEquals(
          List.of(resource),
          permits.sweepUnownedPermits("live", null, 10, id -> false).freedResources());
      assertEquals(1, permits.wakeWaiters(resource).size());
      assertEquals(ACQUIRED, acquire(resource, reclaim(waiter, "live"), "live"));
      cleanupStore();
      store().upsertHeartbeat("live", Instant.now());
    }
  }

  @Test
  void sweepPagesKeepTheCurrentPermitAndReleaseTheOlderClaimOnTheSameNode() {
    var permits = resourcePermitStore();
    String resource = "live-claims";
    permits.configureResource(resource, 2, 60_000, null);
    store().upsertHeartbeat("live", Instant.now());
    JobEntity old = claimNewJob(resource, "live");
    assertEquals(ACQUIRED, acquire(resource, old, "live"));
    scheduleImmediateRetry(old);
    JobEntity current = reclaim(old, "live");
    assertEquals(ACQUIRED, acquire(resource, current, "live"));
    JobEntity waiter = claimNewJob(resource, "live");
    assertEquals(AT_CAPACITY, acquire(resource, waiter, "live"));

    var first = permits.sweepUnownedPermits("live", null, 1, id -> false);
    var second = permits.sweepUnownedPermits("live", first.nextCursor(), 1, id -> false);
    assertTrue(first.nextCursor() != null);
    assertTrue(second.nextCursor() != null);
    assertEquals(1, first.freedResources().size() + second.freedResources().size());
    assertTrue(
        permits
            .sweepUnownedPermits("live", second.nextCursor(), 1, id -> false)
            .freedResources()
            .isEmpty());

    assertEquals(1, permits.wakeWaiters(resource).size());
    assertEquals(ACQUIRED, acquire(resource, reclaim(waiter, "live"), "live"));
    assertEquals(AT_CAPACITY, acquire(resource, claimNewJob(resource, "live"), "live"));
  }

  @Test
  void cleanupOrphanedPermits_removesStaleNodePermits() {
    resourcePermitStore().configureResource("res-orphan", 1, 1000, "orphan test");
    var job = claimNewJob("res-orphan", "stale-node");

    assertEquals(ACQUIRED, acquire("res-orphan", job, "stale-node"));

    store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500);
    int cleaned = resourcePermitStore().cleanupOrphanedPermits(List.of("stale-node"));

    assertTrue(cleaned >= 1, "cleanupOrphanedPermits should remove the stale permit");

    store().cancelJob(job.getId());
    var otherJob = claimNewJob("res-orphan", "node-1");
    assertEquals(
        ACQUIRED,
        acquire("res-orphan", otherJob, "node-1"),
        "Resource should be freed after orphan cleanup");
  }

  @Test
  void missingNodeCleanupReleasesOldPermitAndCapacity() {
    resourcePermitStore().configureResource("missing-node", 1, 1000, null);
    var first = claimNewJob("missing-node", "missing");
    assertEquals(ACQUIRED, acquire("missing-node", first, "missing"));
    store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500);
    assertTrue(
        resourcePermitStore().cleanupPermitsOfMissingNodes(Instant.now().plusSeconds(60)) >= 1);
    store().cancelJob(first.getId());
    var second = claimNewJob("missing-node", "other");
    assertEquals(ACQUIRED, acquire("missing-node", second, "other"));
  }

  @Test
  void cleanupOrphanedPermits_keepsPermitWhileJobRunsOnStaleNode() {
    resourcePermitStore().configureResource("kept-claim", 1, 1000, null);
    var first = claimNewJob("kept-claim", "stale-node");
    assertEquals(ACQUIRED, acquire("kept-claim", first, "stale-node"));
    assertEquals(0, resourcePermitStore().cleanupOrphanedPermits(List.of("stale-node")));
    var other = claimNewJob("kept-claim", "other");
    assertEquals(AT_CAPACITY, acquire("kept-claim", other, "other"));
    assertEquals(1, store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500).reset());
    assertEquals(1, resourcePermitStore().cleanupOrphanedPermits(List.of("stale-node")));
    store().cancelJob(first.getId());
    resourcePermitStore().wakeWaiters("kept-claim");
    other = reclaim(other, "other");
    assertEquals(ACQUIRED, acquire("kept-claim", other, "other"));
  }

  @Test
  void missingNodeCleanupKeepsPermitWhileJobRunsOnMissingNode() {
    resourcePermitStore().configureResource("kept-claim", 1, 1000, null);
    var first = claimNewJob("kept-claim", "stale-node");
    assertEquals(ACQUIRED, acquire("kept-claim", first, "stale-node"));
    assertEquals(
        0, resourcePermitStore().cleanupPermitsOfMissingNodes(Instant.now().plusSeconds(60)));
    var other = claimNewJob("kept-claim", "other");
    assertEquals(AT_CAPACITY, acquire("kept-claim", other, "other"));
    assertEquals(1, store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500).reset());
    assertEquals(
        1, resourcePermitStore().cleanupPermitsOfMissingNodes(Instant.now().plusSeconds(60)));
    store().cancelJob(first.getId());
    resourcePermitStore().wakeWaiters("kept-claim");
    other = reclaim(other, "other");
    assertEquals(ACQUIRED, acquire("kept-claim", other, "other"));
  }

  @Test
  void missingNodeCleanupKeepsPermitOfExistingNode() {
    resourcePermitStore().configureResource("existing-node", 1, 1000, null);
    store().upsertHeartbeat("existing", Instant.now().minusSeconds(3600));
    var first = claimNewJob("existing-node", "existing");
    assertEquals(ACQUIRED, acquire("existing-node", first, "existing"));
    // Cancel moves the holder out of RUNNING without releasing its permit or claiming it again.
    assertTrue(store().cancelJob(first.getId()));
    assertEquals(
        0, resourcePermitStore().cleanupPermitsOfMissingNodes(Instant.now().plusSeconds(60)));
    var second = claimNewJob("existing-node", "other");
    assertEquals(AT_CAPACITY, acquire("existing-node", second, "other"));
  }

  @Test
  void missingNodeCleanupKeepsRecentPermit() {
    resourcePermitStore().configureResource("recent-node", 1, 1000, null);
    var first = claimNewJob("recent-node", "missing");
    assertEquals(ACQUIRED, acquire("recent-node", first, "missing"));
    // Cancel moves the holder out of RUNNING without releasing its permit or claiming it again.
    assertTrue(store().cancelJob(first.getId()));
    assertEquals(
        0, resourcePermitStore().cleanupPermitsOfMissingNodes(Instant.now().minusSeconds(60)));
    var second = claimNewJob("recent-node", "other");
    assertEquals(AT_CAPACITY, acquire("recent-node", second, "other"));
  }

  @Test
  void configureResource_updatesExistingConfig() {
    resourcePermitStore().configureResource("res-reconfig", 1, 1000, "initial");
    resourcePermitStore().configureResource("res-reconfig", 5, 2000, "updated");

    assertEquals(
        2000,
        resourcePermitStore().getPermitRetryDelay("res-reconfig"),
        "Reconfigured resource should have updated retry delay");
  }

  @Test
  void tryAcquirePermit_sameClaimTwice_idempotent() {
    resourcePermitStore().configureResource("res-idem", 1, 1000, "idempotent test");
    var job = claimNewJob("res-idem", "node-1");

    assertEquals(ACQUIRED, acquire("res-idem", job, "node-1"), "First acquire should succeed");
    assertEquals(
        ACQUIRED,
        acquire("res-idem", job, "node-1"),
        "Second acquire by the same claim should be idempotent");

    var otherJob = claimNewJob("res-idem", "node-1");
    assertEquals(
        AT_CAPACITY,
        acquire("res-idem", otherJob, "node-1"),
        "Resource capacity should remain exhausted by the one idempotent permit");
    release("res-idem", job);
    resourcePermitStore().wakeWaiters("res-idem");
    otherJob = reclaim(otherJob, "node-1");
    assertEquals(
        ACQUIRED,
        acquire("res-idem", otherJob, "node-1"),
        "One release frees the one permit the repeated acquire left");
  }

  @Test
  void newerClaimWaitsUntilDeadNodeCleanup() {
    resourcePermitStore().configureResource("res-reclaim", 1, 1000, "orphan reclaim");
    var first = claimNewJob("res-reclaim", "dead-node");
    assertEquals(ACQUIRED, acquire("res-reclaim", first, "dead-node"));

    assertEquals(1, store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500).reset());
    var retry = reclaim(first, "live-node");
    assertEquals(
        AT_CAPACITY,
        acquire("res-reclaim", retry, "live-node"),
        "the dead attempt's permit still counts");
    resourcePermitStore().cleanupOrphanedPermits(List.of("dead-node"));
    resourcePermitStore().wakeWaiters("res-reclaim");
    retry = reclaim(retry, "live-node");
    assertEquals(ACQUIRED, acquire("res-reclaim", retry, "live-node"));
    var other = claimNewJob("res-reclaim", "other-node");
    assertEquals(AT_CAPACITY, acquire("res-reclaim", other, "other-node"));
    resourcePermitStore().cleanupOrphanedPermits(List.of("dead-node"));
    // No free slot: cleanup must not wake the parked job while the live retry holds capacity.
    assertTrue(resourcePermitStore().wakeWaiters("res-reclaim").isEmpty());
    assertEquals(JobStatus.PENDING, store().getJobStatus(other.getId()));
    assertEquals(
        SUPERSEDED,
        acquire("res-reclaim", other, "other-node"),
        "cleanup of the dead node must not free the live retry's permit");
    release("res-reclaim", retry);
    resourcePermitStore().wakeWaiters("res-reclaim");
    other = reclaim(other, "other-node");
    assertEquals(ACQUIRED, acquire("res-reclaim", other, "other-node"));
  }

  @Test
  void newerClaimWaitsUntilOlderClaimReleases() {
    resourcePermitStore().configureResource("res-timeout", 1, 1000, "retry");
    var first = claimNewJob("res-timeout", "node-a");
    assertEquals(ACQUIRED, acquire("res-timeout", first, "node-a"));

    scheduleImmediateRetry(first);
    var retry = reclaim(first, "node-b");
    assertEquals(AT_CAPACITY, acquire("res-timeout", retry, "node-b"));
    release("res-timeout", first);
    resourcePermitStore().wakeWaiters("res-timeout");
    retry = reclaim(retry, "node-b");
    assertEquals(ACQUIRED, acquire("res-timeout", retry, "node-b"));
    release("res-timeout", first);
    var other = claimNewJob("res-timeout", "node-c");
    assertEquals(
        AT_CAPACITY,
        acquire("res-timeout", other, "node-c"),
        "the older claim's release must not free the newer claim's own permit");
  }

  @Test
  void newerClaimOnSameNodeWaitsUntilOlderClaimReleases() {
    resourcePermitStore().configureResource("res-same-node", 1, 1000, "retry");
    var first = claimNewJob("res-same-node", "node-a");
    assertEquals(ACQUIRED, acquire("res-same-node", first, "node-a"));

    scheduleImmediateRetry(first);
    var retry = reclaim(first, "node-a");
    assertEquals(AT_CAPACITY, acquire("res-same-node", retry, "node-a"));
    release("res-same-node", first);
    resourcePermitStore().wakeWaiters("res-same-node");
    retry = reclaim(retry, "node-a");
    assertEquals(ACQUIRED, acquire("res-same-node", retry, "node-a"));
    release("res-same-node", first);
    var other = claimNewJob("res-same-node", "node-c");
    assertEquals(
        AT_CAPACITY,
        acquire("res-same-node", other, "node-c"),
        "the older claim's release must not free the newer claim's own permit");
  }

  @Test
  void newerClaimCountsOlderClaimPermitAgainstCapacity() {
    resourcePermitStore().configureResource("res-two", 2, 1000, "two slots");
    var first = claimNewJob("res-two", "node-a");
    assertEquals(ACQUIRED, acquire("res-two", first, "node-a"));
    scheduleImmediateRetry(first);
    var retry = reclaim(first, "node-b");
    assertEquals(ACQUIRED, acquire("res-two", retry, "node-b"), "a free slot admits the retry");
    assertEquals(ACQUIRED, acquire("res-two", retry, "node-b"));
    var third = claimNewJob("res-two", "node-c");
    assertEquals(
        AT_CAPACITY,
        acquire("res-two", third, "node-c"),
        "the older claim's permit and the retry's permit fill both slots");
    release("res-two", first);
    resourcePermitStore().wakeWaiters("res-two");
    third = reclaim(third, "node-c");
    assertEquals(ACQUIRED, acquire("res-two", third, "node-c"));
  }

  @Test
  void staleAttemptRelease_freesPermitTheNewerAttemptNeverTook() {
    resourcePermitStore().configureResource("res-untaken", 1, 1000, "untaken permit");
    var first = claimNewJob("res-untaken", "node-a");
    assertEquals(ACQUIRED, acquire("res-untaken", first, "node-a"));

    scheduleImmediateRetry(first);
    // The new attempt never asks for the permit, for example because a circuit breaker is open.
    reclaim(first, "node-b");
    release("res-untaken", first);

    var other = claimNewJob("res-untaken", "node-c");
    assertEquals(
        ACQUIRED,
        acquire("res-untaken", other, "node-c"),
        "the old attempt's release frees the permit it still owns");
  }

  @Test
  void tryAcquirePermit_rejectsAttemptWhoseJobWasReset() {
    resourcePermitStore().configureResource("res-stale", 1, 1000, "stale acquire");
    var stalled = claimNewJob("res-stale", "node-a");
    assertEquals(1, store().resetOrphanJobsBefore(Instant.now().plusSeconds(60), 3, 500).reset());

    assertEquals(
        SUPERSEDED,
        acquire("res-stale", stalled, "node-a"),
        "an attempt whose job is no longer RUNNING under its claim must not take a permit");
    var retry = reclaim(stalled, "node-b");
    assertEquals(
        ACQUIRED,
        acquire("res-stale", retry, "node-b"),
        "the rejected attempt must not hold capacity");
  }

  @Test
  void tryAcquirePermit_rejectsOlderClaimWhileNewerClaimRuns() {
    resourcePermitStore().configureResource("res-older", 1, 1000, "older claim");
    var first = claimNewJob("res-older", "node-a");
    scheduleImmediateRetry(first);
    var retry = reclaim(first, "node-b");

    assertEquals(
        SUPERSEDED,
        acquire("res-older", first, "node-a"),
        "the older claim must not take a permit while the newer claim runs");
    assertEquals(ACQUIRED, acquire("res-older", retry, "node-b"));
    var other = claimNewJob("res-older", "node-c");
    assertEquals(AT_CAPACITY, acquire("res-older", other, "node-c"));
  }

  @Test
  void tryAcquirePermit_rejectsAttemptWhoseJobEnded() {
    resourcePermitStore().configureResource("res-ended", 1, 1000, "ended job");
    var ended = claimNewJob("res-ended", "node-a");
    assertTrue(store().cancelJob(ended.getId()));

    assertEquals(
        SUPERSEDED,
        acquire("res-ended", ended, "node-a"),
        "an attempt whose job has ended must not take a permit");
  }

  @Test
  void waitersAreServedInTheOrderTheyStartedWaiting() {
    resourcePermitStore().configureResource("ordered", 1, 60_000, null);
    var holder = claimNewJob("ordered", "holder");
    assertEquals(ACQUIRED, acquire("ordered", holder, "holder"));
    var a = claimDueJob("ordered", Instant.now().minusSeconds(30), JobPriority.NORMAL);
    var b = claimDueJob("ordered", Instant.now().minusSeconds(20), JobPriority.NORMAL);
    Instant original = a.getScheduledTime();
    assertEquals(AT_CAPACITY, acquire("ordered", a, "node"));
    assertEquals(AT_CAPACITY, acquire("ordered", b, "node"));
    release("ordered", holder);
    assertEquals(
        List.of(a.getId()),
        resourcePermitStore().wakeWaiters("ordered").stream().map(w -> w.jobId()).toList());
    assertEquals(
        millis(original), millis(store().findById(a.getId()).orElseThrow().getScheduledTime()));
    // Claim A and a fresh job together, then let the fresh job ask first.
    var c = persist(pendingJob("ordered"));
    var claims = store().claimNextBatch(2, "node");
    assertEquals(2, claims.size());
    var fresh = claims.stream().filter(j -> j.getId().equals(c.getId())).findFirst().orElseThrow();
    var head = claims.stream().filter(j -> j.getId().equals(a.getId())).findFirst().orElseThrow();
    assertEquals(AT_CAPACITY, acquire("ordered", fresh, "node"));
    assertEquals(ACQUIRED, acquire("ordered", head, "node"));
  }

  @Test
  void higherPriorityWaiterGoesFirstThenTheOlderOne() {
    resourcePermitStore().configureResource("priority", 1, 60_000, null);
    var holder = claimNewJob("priority", "holder");
    assertEquals(ACQUIRED, acquire("priority", holder, "holder"));
    var old = claimDueJob("priority", Instant.now().minusSeconds(40), JobPriority.NORMAL);
    var young = claimDueJob("priority", Instant.now().minusSeconds(30), JobPriority.NORMAL);
    var high = claimDueJob("priority", Instant.now().minusSeconds(20), JobPriority.HIGH);
    for (var job : List.of(old, young, high)) {
      assertEquals(AT_CAPACITY, acquire("priority", job, "node"));
    }
    release("priority", holder);
    assertEquals(
        List.of(high.getId()),
        resourcePermitStore().wakeWaiters("priority").stream().map(w -> w.jobId()).toList());
    high = reclaim(high, "node");
    assertEquals(ACQUIRED, acquire("priority", high, "node"));
    release("priority", high);
    assertEquals(
        List.of(old.getId()),
        resourcePermitStore().wakeWaiters("priority").stream().map(w -> w.jobId()).toList());
  }

  @Test
  void waiterWhoseLeaseRanOutStopsCounting() throws InterruptedException {
    resourcePermitStore().configureResource("expired", 1, 1000, null);
    var holder = claimNewJob("expired", "holder");
    assertEquals(ACQUIRED, acquire("expired", holder, "holder"));
    var old = claimNewJob("expired", "old");
    var young = claimNewJob("expired", "young");
    assertEquals(AT_CAPACITY, acquire("expired", old, "old"));
    long parkedAt = System.nanoTime();
    release("expired", holder);
    // The lease is measured on the database clock, so wait it out with a small margin.
    long leaseEnd =
        parkedAt + Duration.ofMillis(ResourceWaiterLease.leaseMillis(1000) + 250).toNanos();
    while (System.nanoTime() < leaseEnd) {
      Thread.sleep(Math.max(1, Duration.ofNanos(leaseEnd - System.nanoTime()).toMillis()));
    }
    assertTrue(resourcePermitStore().wakeWaiters("expired").isEmpty());
    assertEquals(ACQUIRED, acquire("expired", young, "young"));
  }

  @Test
  void pausedWaiterDoesNotCount() {
    batchStore();
    resourcePermitStore().configureResource("paused", 1, 60_000, null);
    var holder = claimNewJob("paused", "holder");
    assertEquals(ACQUIRED, acquire("paused", holder, "holder"));
    var parent = newBatchParentJob();
    parent.setScheduledTime(Instant.now().plusSeconds(3600));
    parent = persist(parent);
    persistBatch(parent.getId(), 1);
    var child = pendingJob("paused");
    child.setDependsOn(parent.getId());
    child.setJobType(JobExecutionType.BATCH_CHILD);
    child = persist(child);
    var running = store().claimNextBatch(1, "child").get(0);
    assertEquals(child.getId(), running.getId());
    assertTrue(store().transitionToPaused(parent.getId(), JobStatus.PENDING));
    batchStore().pauseBatchChildren(parent.getId());
    assertEquals(AT_CAPACITY, acquire("paused", running, "child"));
    assertEquals(JobStatus.PAUSED, store().getJobStatus(child.getId()));
    release("paused", holder);
    assertTrue(resourcePermitStore().wakeWaiters("paused").isEmpty());
    assertEquals(ACQUIRED, acquire("paused", claimNewJob("paused", "fresh"), "fresh"));
  }

  @Test
  void findResourcesWithWaitersPagesInAscendingOrder() {
    for (String resource : List.of("page-c", "page-a", "page-b")) {
      resourcePermitStore().configureResource(resource, 1, 60_000, null);
      var holder = claimNewJob(resource, "holder");
      assertEquals(ACQUIRED, acquire(resource, holder, "holder"));
      for (int i = 0; i < 2; i++) {
        var waiter = claimNewJob(resource, "waiter");
        assertEquals(AT_CAPACITY, acquire(resource, waiter, "waiter"));
      }
    }

    assertEquals(
        List.of("page-a", "page-b"), resourcePermitStore().findResourcesWithWaiters(null, 2));
    assertEquals(List.of("page-c"), resourcePermitStore().findResourcesWithWaiters("page-b", 2));
    assertTrue(resourcePermitStore().findResourcesWithWaiters("page-c", 2).isEmpty());
  }

  @Test
  void staleWaiterRowsAreSkippedAndRemoved() {
    resourcePermitStore().configureResource("stale", 1, 60_000, null);
    var holder = claimNewJob("stale", "holder");
    assertEquals(ACQUIRED, acquire("stale", holder, "holder"));
    var waiter = claimNewJob("stale", "waiter");
    assertEquals(AT_CAPACITY, acquire("stale", waiter, "waiter"));
    assertTrue(store().cancelJob(waiter.getId()));
    release("stale", holder);
    assertTrue(resourcePermitStore().wakeWaiters("stale").isEmpty());
    assertEquals(ACQUIRED, acquire("stale", claimNewJob("stale", "fresh"), "fresh"));
    assertEquals(List.of("stale"), resourcePermitStore().findResourcesWithWaiters(null, 10));
    assertEquals(1, resourcePermitStore().deleteStaleWaiters(10));
    assertTrue(resourcePermitStore().findResourcesWithWaiters(null, 10).isEmpty());
  }

  @Test
  void wakeUpWakesAsManyWaitersAsArePermitsFree() {
    resourcePermitStore().configureResource("many", 2, 60_000, null);
    var h1 = claimNewJob("many", "h1");
    var h2 = claimNewJob("many", "h2");
    assertEquals(ACQUIRED, acquire("many", h1, "h1"));
    assertEquals(ACQUIRED, acquire("many", h2, "h2"));
    var a = claimDueJob("many", Instant.now().minusSeconds(40), JobPriority.NORMAL);
    var b = claimDueJob("many", Instant.now().minusSeconds(30), JobPriority.NORMAL);
    var c = claimDueJob("many", Instant.now().minusSeconds(20), JobPriority.NORMAL);
    for (var job : List.of(a, b, c)) assertEquals(AT_CAPACITY, acquire("many", job, "node"));
    release("many", h1);
    release("many", h2);
    assertEquals(
        List.of(a.getId(), b.getId()),
        resourcePermitStore().wakeWaiters("many").stream().map(w -> w.jobId()).toList());
    // Running heads consume the first two free slots even before acquiring their permits.
    assertEquals(2, store().claimNextBatch(2, "node").size());
    resourcePermitStore().configureResource("many", 3, 60_000, null);
    assertEquals(
        List.of(c.getId()),
        resourcePermitStore().wakeWaiters("many").stream().map(w -> w.jobId()).toList());
  }

  @Test
  void wakeUpRestoresTheWaitersOriginalDueTime() {
    resourcePermitStore().configureResource("due", 1, 60_000, null);
    var holder = claimNewJob("due", "holder");
    assertEquals(ACQUIRED, acquire("due", holder, "holder"));
    var waiter =
        claimDueJob(
            "due",
            Instant.now().minusSeconds(10).truncatedTo(ChronoUnit.MILLIS),
            JobPriority.NORMAL);
    assertEquals(AT_CAPACITY, acquire("due", waiter, "node"));
    release("due", holder);
    var woken = resourcePermitStore().wakeWaiters("due");
    assertEquals(List.of(waiter.getId()), woken.stream().map(w -> w.jobId()).toList());
    assertEquals(
        millis(waiter.getScheduledTime()),
        millis(store().findById(waiter.getId()).orElseThrow().getScheduledTime()));
    // Already-due PENDING heads still produce a wake hint.
    assertEquals(woken, resourcePermitStore().wakeWaiters("due"));
  }

  @Test
  void supersededAttemptParksNothing() {
    resourcePermitStore().configureResource("superseded", 1, 60_000, null);
    var holder = claimNewJob("superseded", "holder");
    assertEquals(ACQUIRED, acquire("superseded", holder, "holder"));
    var old = claimNewJob("superseded", "old");
    scheduleImmediateRetry(old);
    var current = reclaim(old, "current");
    assertEquals(SUPERSEDED, acquire("superseded", old, "old"));
    var reloaded = store().findById(old.getId()).orElseThrow();
    assertEquals(JobStatus.RUNNING, reloaded.getStatus());
    assertEquals(current.getClaimSeq(), reloaded.getClaimSeq());
    assertTrue(resourcePermitStore().findResourcesWithWaiters(null, 10).isEmpty());
  }

  @Test
  void missParksTheJobInsideTheAcquire() {
    resourcePermitStore().configureResource("park", 1, 60_000, null);
    var holder = claimNewJob("park", "holder");
    assertEquals(ACQUIRED, acquire("park", holder, "holder"));
    var waiter = claimNewJob("park", "waiter");
    Instant before = Instant.now();
    assertEquals(AT_CAPACITY, acquire("park", waiter, "waiter"));
    Instant after = Instant.now();
    var parked = store().findById(waiter.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, parked.getStatus());
    assertNull(parked.getPickedBy());
    assertNull(parked.getPickedAt());
    assertEquals("Waiting for resource: park", parked.getLastError());
    assertEquals(waiter.getAttempts(), parked.getAttempts());
    assertTrue(parked.getScheduledTime().isAfter(before.plusSeconds(58)));
    assertTrue(parked.getScheduledTime().isBefore(after.plusSeconds(62)));
  }

  @Test
  void userRescheduleRemovesTheWaiterForBothGenericUpdatePaths() {
    resourcePermitStore().configureResource("reschedule", 1, 60_000, null);
    var holder = claimNewJob("reschedule", "holder");
    assertEquals(ACQUIRED, acquire("reschedule", holder, "holder"));
    for (boolean changeAnotherHotField : List.of(false, true)) {
      var waiter = claimNewJob("reschedule", "waiter");
      assertEquals(AT_CAPACITY, acquire("reschedule", waiter, "waiter"));
      var parked = store().findById(waiter.getId()).orElseThrow();
      var userTime = Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.MILLIS);
      parked.setScheduledTime(userTime);
      if (changeAnotherHotField) parked.setAttempts(parked.getAttempts() + 1);
      store().save(parked);
      assertTrue(resourcePermitStore().findResourcesWithWaiters(null, 10).isEmpty());
      assertEquals(
          userTime, millis(store().findById(waiter.getId()).orElseThrow().getScheduledTime()));
    }
  }

  /** Pins removal of the old waiter line when only the job's resource changes. */
  @Test
  void changingTheResourceMovesTheJobOutOfTheOldLine() {
    resourcePermitStore().configureResource("old-res", 1, 0, null);
    resourcePermitStore().configureResource("new-res", 1, 0, null);
    var oldHolder = claimNewJob("old-res", "old-holder");
    assertEquals(ACQUIRED, acquire("old-res", oldHolder, "old-holder"));
    var newHolder = claimNewJob("new-res", "new-holder");
    assertEquals(ACQUIRED, acquire("new-res", newHolder, "new-holder"));
    var waiter = claimNewJob("old-res", "waiter");
    assertEquals(AT_CAPACITY, acquire("old-res", waiter, "waiter"));

    var parked = store().findById(waiter.getId()).orElseThrow();
    parked.setResourceName("new-res");
    store().save(parked);
    assertTrue(resourcePermitStore().findResourcesWithWaiters(null, 10).isEmpty());

    var reclaimed = reclaim(waiter, "waiter");
    assertEquals(AT_CAPACITY, acquire("new-res", reclaimed, "waiter"));
    assertEquals(List.of("new-res"), resourcePermitStore().findResourcesWithWaiters(null, 10));
  }

  /** Pins parking and a current waiter lease at the maximum integer retry delay. */
  @Test
  void retryDelayAtTheIntLimitStillParksAndCounts() {
    resourcePermitStore().configureResource("long-delay", 1, Integer.MAX_VALUE, null);
    var holder = claimNewJob("long-delay", "holder");
    assertEquals(ACQUIRED, acquire("long-delay", holder, "holder"));
    var waiter = claimNewJob("long-delay", "waiter");
    assertEquals(AT_CAPACITY, acquire("long-delay", waiter, "waiter"));
    assertEquals(List.of("long-delay"), resourcePermitStore().findResourcesWithWaiters(null, 10));
    var parked = store().findById(waiter.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, parked.getStatus());
    assertTrue(parked.getScheduledTime().isAfter(Instant.now().plus(Duration.ofDays(20))));

    release("long-delay", holder);
    assertEquals(AT_CAPACITY, acquire("long-delay", claimNewJob("long-delay", "fresh"), "fresh"));
  }

  /** Pins stale-resource parking without joining a line for the job's previous resource. */
  @Test
  void staleAttemptForTheOldResourceParksWithoutJoiningItsLine() {
    resourcePermitStore().configureResource("old-res", 1, 0, null);
    resourcePermitStore().configureResource("new-res", 1, 0, null);
    var oldHolder = claimNewJob("old-res", "old-holder");
    assertEquals(ACQUIRED, acquire("old-res", oldHolder, "old-holder"));
    var newHolder = claimNewJob("new-res", "new-holder");
    assertEquals(ACQUIRED, acquire("new-res", newHolder, "new-holder"));
    var waiter = claimNewJob("old-res", "waiter");
    assertEquals(AT_CAPACITY, acquire("old-res", waiter, "waiter"));
    var attempt = reclaim(waiter, "waiter");
    var moved = store().findById(waiter.getId()).orElseThrow();
    moved.setResourceName("new-res");
    store().save(moved);
    assertTrue(resourcePermitStore().findResourcesWithWaiters(null, 10).isEmpty());

    assertEquals(AT_CAPACITY, acquire("old-res", attempt, "waiter"));
    assertTrue(resourcePermitStore().findResourcesWithWaiters(null, 10).isEmpty());
    var next = reclaim(attempt, "waiter");
    assertEquals(AT_CAPACITY, acquire("new-res", next, "waiter"));
    assertEquals(List.of("new-res"), resourcePermitStore().findResourcesWithWaiters(null, 10));
    release("old-res", oldHolder);
    assertTrue(resourcePermitStore().wakeWaiters("old-res").isEmpty());
    assertTrue(resourcePermitStore().wakeWaiters("new-res").isEmpty());
  }

  @Test
  void parkRejectsStaleSave() {
    String resource = "res-stale-park";
    resourcePermitStore().configureResource(resource, 1, 60_000, "stale save");
    JobEntity holder = claimNewJob(resource, "node-a");
    assertEquals(ACQUIRED, acquire(resource, holder, "node-a"));
    JobEntity waiter = claimNewJob(resource, "node-b");
    JobEntity stale = store().findById(waiter.getId()).orElseThrow();
    assertEquals(AT_CAPACITY, acquire(resource, waiter, "node-b"));
    assertStaleSaveRejected(stale);
    JobEntity parked = store().findById(waiter.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, parked.getStatus());
    assertNull(parked.getPickedBy());
    assertEquals(List.of(resource), resourcePermitStore().findResourcesWithWaiters(null, 10));
  }

  @Test
  void wakeRejectsStaleSave() {
    String resource = "res-stale-wake";
    resourcePermitStore().configureResource(resource, 1, 60_000, "stale save");
    JobEntity holder = claimNewJob(resource, "node-a");
    assertEquals(ACQUIRED, acquire(resource, holder, "node-a"));
    JobEntity waiter = claimNewJob(resource, "node-b");
    assertEquals(AT_CAPACITY, acquire(resource, waiter, "node-b"));
    JobEntity stale = store().findById(waiter.getId()).orElseThrow();
    release(resource, holder);
    assertEquals(1, resourcePermitStore().wakeWaiters(resource).size());
    assertStaleSaveRejected(stale);
    JobEntity woken = store().findById(waiter.getId()).orElseThrow();
    assertTrue(woken.getScheduledTime().isBefore(stale.getScheduledTime()));
    assertEquals(List.of(resource), resourcePermitStore().findResourcesWithWaiters(null, 10));
  }

  private JobEntity claimDueJob(String resource, Instant due, JobPriority priority) {
    var job = pendingJob(resource);
    job.setScheduledTime(due);
    job.setPriority(priority);
    var saved = persist(job);
    return reclaim(saved, "node");
  }

  private static Instant millis(Instant value) {
    return value.truncatedTo(ChronoUnit.MILLIS);
  }

  private AcquireResult acquire(String resource, JobEntity claimed, String nodeId) {
    return resourcePermitStore()
        .tryAcquirePermit(resource, claimed.getId(), claimed.getClaimSeq(), nodeId);
  }

  private void release(String resource, JobEntity claimed) {
    resourcePermitStore().releasePermit(resource, claimed.getId(), claimed.getClaimSeq());
  }

  private JobEntity claimNewJob(String resource, String nodeId) {
    var pending = persist(pendingJob(resource));
    var claimed = store().claimNextBatch(1, nodeId);
    assertEquals(1, claimed.size());
    assertEquals(pending.getId(), claimed.get(0).getId());
    return claimed.get(0);
  }

  private JobEntity pendingJob(String resource) {
    var job = newPendingJob();
    job.setResourceName(resource);
    return job;
  }

  private JobEntity reclaim(JobEntity previous, String nodeId) {
    var claimed = store().claimNextBatch(1, nodeId);
    assertEquals(1, claimed.size());
    assertEquals(previous.getId(), claimed.get(0).getId());
    assertTrue(claimed.get(0).getClaimSeq() > previous.getClaimSeq());
    return claimed.get(0);
  }

  /** Puts a claimed job back to PENDING and due now, as a hard timeout with retries left does. */
  private void scheduleImmediateRetry(JobEntity claimed) {
    assertTrue(
        store()
            .scheduleJobRetry(
                claimed.getId(),
                "timed out",
                Instant.now().minusSeconds(5),
                claimed.getAttempts() + 1,
                claimed.getClaimSeq()));
  }
}
