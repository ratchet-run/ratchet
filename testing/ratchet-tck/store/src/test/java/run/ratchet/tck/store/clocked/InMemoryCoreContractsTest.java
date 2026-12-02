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
package run.ratchet.tck.store.clocked;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.json.JsonException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionPlan.DependencyTransition;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.tck.store.AbstractActiveBusinessKeyContract;
import run.ratchet.tck.store.AbstractBusinessKeyReservationContract;
import run.ratchet.tck.store.AbstractCoreOnlyStoreContract;
import run.ratchet.tck.store.AbstractDualWriteInvariantContract;
import run.ratchet.tck.store.AbstractIdempotencyKeyReservationContract;
import run.ratchet.tck.store.AbstractJobBatchStatusStoreContract;
import run.ratchet.tck.store.AbstractJobBulkStoreContract;
import run.ratchet.tck.store.AbstractJobClaimStoreContract;
import run.ratchet.tck.store.AbstractJobCrudStoreContract;
import run.ratchet.tck.store.AbstractJobPauseStoreContract;
import run.ratchet.tck.store.AbstractJobRetryStoreContract;
import run.ratchet.tck.store.AbstractJobTerminalStoreContract;
import run.ratchet.tck.store.AbstractNodeStoreContract;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract;
import run.ratchet.tck.store.AbstractTagStoreContract;
import run.ratchet.tck.store.AbstractUnicodeStringKeyStoreContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class InMemoryCoreContractsTest {
  private final InMemoryJobStore memory = new InMemoryJobStore(Clock.systemUTC());

  @Test
  void concurrentPickupsAndRetryChargesHaveOneWinner() throws Exception {
    var job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    memory.create(job);
    var start = new CyclicBarrier(2);
    var pool = Executors.newFixedThreadPool(2);
    try {
      Callable<Boolean> pickup =
          () -> {
            start.await(5, TimeUnit.SECONDS);
            return memory.tryPickUpJob(job.getId(), Thread.currentThread().getName());
          };
      var first = pool.submit(pickup);
      var second = pool.submit(pickup);
      assertNotEquals(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS));
      var claim = memory.currentClaim(job.getId()).orElseThrow();
      Callable<Integer> charge =
          () -> {
            start.await(5, TimeUnit.SECONDS);
            return memory.incrementRetryAttempt(job.getId(), claim.claimSeq(), claim.attempts());
          };
      var left = pool.submit(charge);
      var right = pool.submit(charge);
      assertEquals(
          List.of(-1, 1),
          Stream.of(left.get(5, TimeUnit.SECONDS), right.get(5, TimeUnit.SECONDS))
              .sorted()
              .toList());
      assertEquals(1, memory.findById(job.getId()).orElseThrow().getAttempts());
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void executionHistoryRemainsOrderedWhenAnEarlierAttemptIsUpdated() {
    var job = memory.create(new JobEntity());
    var first = memory.saveExecution(JobExecutionEntity.start(job.getId(), 1, "node"));
    var second = memory.saveExecution(JobExecutionEntity.start(job.getId(), 2, "node"));
    first.setStatus(ExecutionStatus.FAILED);
    memory.saveExecution(first);

    var page = memory.findExecutionsByJobId(job.getId(), 2, 0);
    assertEquals(
        List.of(first.getId(), second.getId()),
        page.stream().map(JobExecutionEntity::getId).toList());
    assertEquals(ExecutionStatus.FAILED, page.get(0).getStatus());
    assertEquals(second.getId(), memory.findExecutionsByJobId(job.getId(), 1, 1).get(0).getId());
    assertEquals(second.getId(), memory.findLatestExecution(job.getId()).orElseThrow().getId());
    assertEquals(2, memory.countExecutionAttempts(job.getId()));
  }

  @Test
  void startupOrphanRecoveryNormalizesTheClaimOwner() {
    var job = memory.create(new JobEntity());
    var other = memory.create(new JobEntity());
    assertTrue(memory.tryPickUpJob(job.getId(), "  worker  "));
    assertTrue(memory.tryPickUpJob(other.getId(), "worker-other"));
    assertEquals("worker", memory.findById(job.getId()).orElseThrow().getPickedBy());

    assertEquals(
        new OrphanRecovery(1, 1, 0, List.of()), memory.resetOrphanJobsForNode("  worker  ", 2, 10));
    assertEquals(JobStatus.PENDING, memory.getJobStatus(job.getId()));
    assertEquals(JobStatus.RUNNING, memory.getJobStatus(other.getId()));
  }

  @ParameterizedTest
  @ValueSource(strings = {"{broken", "{} {}"})
  void malformedReplacementLeavesTheWholeCompletionUnchanged(String malformed) {
    var parent = memory.create(new JobEntity());
    assertTrue(memory.tryPickUpJob(parent.getId(), "worker"));
    var first = dependentOf(parent);
    var second = dependentOf(parent);
    var plan =
        completion(
            parent,
            transition(first, JobStatus.WAITING, serializedReplacement(), null),
            transition(second, JobStatus.WAITING, malformed, null));

    assertThrows(JsonException.class, () -> memory.commitCompletion(plan));

    assertEquals(JobStatus.RUNNING, memory.getJobStatus(parent.getId()));
    assertFalse(
        memory.wasCompletionCommitted(
            parent.getId(), JobStatus.SUCCEEDED, plan.expectedClaimSeq(), plan.commitToken()));
    for (JobEntity original : List.of(first, second)) {
      var current = memory.findById(original.getId()).orElseThrow();
      assertEquals(original.getStatus(), current.getStatus());
      assertEquals(original.getVersion(), current.getVersion());
      assertEquals(original.getPayload().target(), current.getPayload().target());
      assertEquals(original.getTargetClass(), current.getTargetClass());
    }
  }

  @Test
  void noReplacementAndCanceledTransitionsRetainExistingPayloads() {
    var parent = memory.create(new JobEntity());
    assertTrue(memory.tryPickUpJob(parent.getId(), "worker"));
    var retained = dependentOf(parent);
    var canceled = dependentOf(parent);

    assertTrue(
        memory
            .commitCompletion(
                completion(
                    parent,
                    transition(retained, JobStatus.WAITING, null, null),
                    transition(canceled, JobStatus.CANCELED, "{ignored", "ignored-key")))
            .committed());

    assertEquals(JobStatus.WAITING, memory.getJobStatus(retained.getId()));
    assertEquals(JobStatus.CANCELED, memory.getJobStatus(canceled.getId()));
    for (JobEntity original : List.of(retained, canceled)) {
      var current = memory.findById(original.getId()).orElseThrow();
      assertEquals(original.getTargetClass(), current.getTargetClass());
      assertEquals(original.getMethodName(), current.getMethodName());
      assertEquals(original.getEncryptionKeyId(), current.getEncryptionKeyId());
      assertEquals(original.getPayload().target(), current.getPayload().target());
    }
  }

  private JobEntity dependentOf(JobEntity parent) {
    var dependent = new JobEntity();
    dependent.setDependsOn(parent.getId());
    dependent.setJobType(JobExecutionType.SINGLE);
    dependent.setScheduledTime(Instant.parse("2020-01-01T00:00:00Z"));
    dependent.setPayload(new JobPayload("example.Original", "run", "()V", false, List.of(), null));
    return memory.findById(memory.create(dependent).getId()).orElseThrow();
  }

  private JobCompletionPlan completion(JobEntity parent, DependencyTransition... dependencies) {
    var claim = memory.currentClaim(parent.getId()).orElseThrow();
    var now = Instant.now();
    return new JobCompletionPlan(
        parent.getId(),
        JobStatus.RUNNING,
        JobStatus.SUCCEEDED,
        null,
        null,
        null,
        claim.attempts(),
        now,
        now,
        0L,
        0L,
        null,
        null,
        List.of(dependencies),
        claim.claimSeq(),
        claim.attempts(),
        List.of(),
        UUID.randomUUID(),
        null);
  }

  private static DependencyTransition transition(
      JobEntity job, JobStatus status, String payload, String keyId) {
    return new DependencyTransition(
        job.getId(),
        job.getStatus(),
        job.getVersion(),
        job.getScheduledTime(),
        status,
        job.getScheduledTime(),
        job.getJobType(),
        payload,
        keyId);
  }

  private static String serializedReplacement() {
    return PayloadSerializerHolder.get()
        .serialize(
            new JobPayload(
                "example.Replacement",
                "accept",
                "(Ljava/lang/String;)V",
                true,
                List.of("bound-argument"),
                null));
  }

  @Test
  void failedBulkCapturePublishesNoRowsOrReservations() {
    var valid = new JobEntity();
    valid.setIdempotencyKey("valid-idempotency");
    valid.setBusinessKey("valid-business");
    var broken =
        new JobEntity() {
          @Override
          public List<String> getTags() {
            throw new IllegalStateException("simulated capture failure");
          }
        };
    assertThrows(IllegalStateException.class, () -> memory.bulkInsert(List.of(valid, broken)));
    assertTrue(memory.findById(valid.getId()).isEmpty());
    assertTrue(memory.findOriginalJobIdByIdempotencyKey("valid-idempotency").isEmpty());
    assertTrue(memory.findBusinessKeyHolder("valid-business").isEmpty());
  }

  @Test
  void tagChangesRequireAnExplicitStoreWrite() {
    var job = new JobEntity();
    var tags = new ArrayList<>(List.of("first"));
    job.setTags(tags);
    memory.create(job);
    tags.add("caller");
    var loaded = memory.findById(job.getId()).orElseThrow();
    loaded.getTags().add("reader");
    memory.insertTags(job.getId(), List.of("first", "second"));
    assertEquals(List.of("first", "second"), memory.findById(job.getId()).orElseThrow().getTags());
    assertEquals(2, memory.deleteTagsByJobId(job.getId()));
    assertTrue(memory.findById(job.getId()).orElseThrow().getTags().isEmpty());
  }

  interface Binding extends JobStoreContractFixture {
    @Override
    InMemoryJobStore store();

    @Override
    default JobEntity newPendingJob() {
      JobEntity job = new JobEntity();
      job.setStatus(JobStatus.PENDING);
      job.setJobType(JobExecutionType.SINGLE);
      job.setScheduledTime(Instant.now().minusSeconds(1));
      job.setIdempotencyKey(UUID.randomUUID().toString());
      job.setPayload(
          new JobPayload("com.example.TestJob", "execute", "()V", false, List.of(), null));
      return job;
    }

    @Override
    default JobEntity newBatchParentJob() {
      JobEntity job = newPendingJob();
      job.setJobType(JobExecutionType.BATCH_PARENT);
      return job;
    }

    @Override
    default void cleanupStore() {
      store().reset();
    }

    @Override
    default boolean isStaleWriteException(Throwable error) {
      return error instanceof RatchetOptimisticLockException;
    }
  }

  @Nested
  class CoreOnly extends AbstractCoreOnlyStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }

    @Override
    protected JobStoreContractFixture fixture() {
      return this;
    }
  }

  @Nested
  class JobCrudStore extends AbstractJobCrudStoreContract implements Binding {
    @Override
    protected RuntimeException staleWriteProbeException() {
      return new RatchetOptimisticLockException("probe");
    }

    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class JobClaimStore extends AbstractJobClaimStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class JobTerminalStore extends AbstractJobTerminalStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class JobRetryStore extends AbstractJobRetryStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class JobPauseStore extends AbstractJobPauseStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class JobBatchStatusStore extends AbstractJobBatchStatusStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class JobBulkStore extends AbstractJobBulkStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class NodeStore extends AbstractNodeStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class TagStore extends AbstractTagStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class UnicodeStringKeyStore extends AbstractUnicodeStringKeyStoreContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class ActiveBusinessKey extends AbstractActiveBusinessKeyContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class BusinessKeyReservation extends AbstractBusinessKeyReservationContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class IdempotencyKeyReservation extends AbstractIdempotencyKeyReservationContract
      implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class DualWriteInvariant extends AbstractDualWriteInvariantContract implements Binding {
    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }

  @Nested
  class PayloadEncryptionStore extends AbstractPayloadEncryptionStoreContract implements Binding {
    @Test
    void completionUpdatesRoutingForAnEncryptedReplacement() {
      var parent = memory.create(new JobEntity());
      assertTrue(memory.tryPickUpJob(parent.getId(), "worker"));
      var child = dependentOf(parent);
      String stored =
          PayloadEncryptor.encryptArgs(
              serializedReplacement(),
              true,
              EncryptionTarget.rowBound(ProtectedSurface.PAYLOAD_ARGS, child.getId()));
      assertFalse(stored.contains("bound-argument"));

      assertTrue(
          memory
              .commitCompletion(
                  completion(
                      parent,
                      transition(child, JobStatus.PENDING, stored, JobEncryption.keyId(true))))
              .committed());

      var updated = memory.findById(child.getId()).orElseThrow();
      assertEquals("example.Replacement", updated.getTargetClass());
      assertEquals("accept", updated.getMethodName());
      assertEquals(List.of("bound-argument"), updated.getPayload().args());
    }

    @Override
    public InMemoryJobStore store() {
      return memory;
    }
  }
}
