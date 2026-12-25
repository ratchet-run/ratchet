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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.json.JsonException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.LocalEncryptionKey;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionPlan.DependencyTransition;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.store.util.StoredDataFailure;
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

  @ParameterizedTest
  @EnumSource(
      value = JobQuerySortField.class,
      names = {"PRIORITY", "SCHEDULED_TIME"})
  void malformedRetryCursorSelectsTheFirstPage(JobQuerySortField field) {
    Instant earlier = Instant.parse("2020-01-01T09:00:00Z");
    var first = failedJob(earlier, earlier, JobPriority.LOW);
    var second = failedJob(earlier.plusSeconds(60), earlier.plusSeconds(60), JobPriority.HIGH);
    String invalid = new JobQueryCursor(field, true, "invalid", first.getId()).encode();

    assertEquals(
        1,
        memory.resetFailedToPending(
            JobFilter.builder().sortField(field).sortAscending(true).cursor(invalid).build(), 1));

    assertEquals(JobStatus.PENDING, memory.getJobStatus(first.getId()));
    assertEquals(JobStatus.FAILED, memory.getJobStatus(second.getId()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failedRetrySortsAndSeeksByTerminalSchedule(boolean useCursor) {
    Instant nine = Instant.parse("2020-01-01T09:00:00Z");
    Instant ten = nine.plusSeconds(3600);
    Instant eleven = ten.plusSeconds(3600);
    var later = failedJob(ten, eleven, JobPriority.NORMAL);
    var earlier = failedJob(nine.minusSeconds(3600), ten, JobPriority.NORMAL);
    var fallback = new JobEntity();
    fallback.setStatus(JobStatus.FAILED);
    fallback.setJobType(JobExecutionType.SINGLE);
    fallback.setCreatedAt(nine);
    fallback.setScheduledTime(eleven.plusSeconds(3600));
    memory.create(fallback);
    var filter =
        JobFilter.builder().sortField(JobQuerySortField.SCHEDULED_TIME).sortAscending(true);
    if (useCursor) {
      filter.cursor(
          new JobQueryCursor(
                  JobQuerySortField.SCHEDULED_TIME, true, nine.toString(), fallback.getId())
              .encode());
    }

    assertEquals(1, memory.resetFailedToPending(filter.build(), 1));

    assertEquals(JobStatus.FAILED, memory.getJobStatus(later.getId()));
    assertEquals(
        useCursor ? JobStatus.PENDING : JobStatus.FAILED, memory.getJobStatus(earlier.getId()));
    assertEquals(
        useCursor ? JobStatus.FAILED : JobStatus.PENDING, memory.getJobStatus(fallback.getId()));
  }

  @Test
  void saveCannotRecreateADeletedJob() {
    var job = memory.save(new JobEntity());
    var stored = memory.findById(job.getId()).orElseThrow();
    memory.delete(job.getId());
    stored.setScheduledTime(Instant.parse("2020-01-01T09:00:00Z"));

    assertThrows(IllegalStateException.class, () -> memory.save(stored));

    assertTrue(memory.findById(job.getId()).isEmpty());
  }

  @Test
  void signalDeliveryUsesTheStoredKeySpelling() {
    Instant now = Instant.now();
    var waiting = new JobEntity();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey("approval ");
    waiting.setSignalTimeout(now.minusSeconds(60));
    var id = memory.create(waiting).getId();

    var expired = memory.findTimedOutSignalJobs(now, 1, null).get(0);
    assertEquals("approval ", expired.signalKey());
    assertEquals(
        0,
        memory.deliverSignalByKey("approval", null, "RAW", "APPROVED", null, "user", now, "miss"));
    assertEquals(JobStatus.WAITING, memory.getJobStatus(id));
    assertEquals(
        1,
        memory.deliverSignalByKey(
            expired.signalKey(), null, "RAW", "APPROVED", null, "user", now, "match"));
    assertEquals(JobStatus.PENDING, memory.getJobStatus(id));
  }

  @Test
  void ordinaryAndTypedClaimSkipNonExecutableJobs() {
    Instant due = Instant.parse("2020-01-01T09:00:00Z");
    var parent = pendingJob(JobExecutionType.BATCH_PARENT, due, JobPriority.HIGH);
    var child = pendingJob(JobExecutionType.CHAIN_STEP, due, JobPriority.NORMAL);

    assertEquals(
        List.of(child.getId()),
        memory.claimNextBatch(1, "worker").stream().map(JobEntity::getId).toList());

    assertTrue(
        memory.claimNextBatchOptimized(JobExecutionType.BATCH_PARENT, 1, "worker").isEmpty());
    assertEquals(JobStatus.PENDING, memory.getJobStatus(parent.getId()));
  }

  @Test
  void cancelByTagLeavesRecurringRowsActive() {
    Instant due = Instant.parse("2020-01-01T09:00:00Z");
    var recurring = memory.seedRecurringMaster(due, JobPriority.HIGH);
    var single = pendingJob(JobExecutionType.SINGLE, due, JobPriority.NORMAL);
    memory.insertTags(recurring.getId(), List.of("run"));
    memory.insertTags(single.getId(), List.of("run"));

    assertEquals(1, memory.cancelJobsByTag("run"));

    assertEquals(JobStatus.PENDING, memory.getJobStatus(recurring.getId()));
    assertEquals(JobStatus.CANCELED, memory.getJobStatus(single.getId()));
  }

  @Test
  void explicitNodeDeleteKeepsHoldsButCutoffDeleteRemovesHeartbeat() {
    Instant timestamp = Instant.parse("2020-01-01T09:00:00Z");
    var job = new JobEntity();
    job.setBusinessKey("reserved");
    job.setJobType(JobExecutionType.SINGLE);
    memory.create(job);
    memory.upsertHeartbeat("worker", timestamp);
    memory.upsertHeartbeat("recent", timestamp.plusSeconds(60));
    assertTrue(memory.tryPickUpJob(job.getId(), "worker"));
    assertTrue(memory.cancelRunningJob(job.getId(), memory.getDatabaseTime().plusSeconds(60)));

    assertEquals(0, memory.deleteInactiveNodesByIds(List.of("worker")));
    assertEquals(1, memory.deleteInactiveNodesSince(timestamp.plusNanos(1)));

    assertTrue(memory.findNodeById("worker").isEmpty());
    assertTrue(memory.findNodeById("recent").isPresent());
    assertTrue(memory.findBusinessKeyHolder("reserved").isPresent());
  }

  @Test
  void bulkShutdownClosesOnlyExecutionsOfResetJobs() {
    var owned = memory.create(new JobEntity());
    var other = memory.create(new JobEntity());
    var unclaimed = memory.create(new JobEntity());
    assertTrue(memory.tryPickUpJob(owned.getId(), "worker"));
    assertTrue(memory.tryPickUpJob(other.getId(), "other"));
    memory.saveExecution(JobExecutionEntity.start(owned.getId(), 2, "worker"));
    memory.saveExecution(JobExecutionEntity.start(other.getId(), 1, "other"));
    memory.saveExecution(JobExecutionEntity.start(unclaimed.getId(), 1, "worker"));
    var earlier = JobExecutionEntity.start(owned.getId(), 1, "worker");
    earlier.setStatus(ExecutionStatus.SUCCEEDED);
    memory.saveExecution(earlier);

    assertEquals(1, memory.resetRunningJobs("worker"));

    var closed = memory.findLatestExecution(owned.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, memory.getJobStatus(owned.getId()));
    assertEquals(ExecutionStatus.FAILED, closed.getStatus());
    assertEquals(JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE, closed.getErrorMessage());
    assertNotNull(closed.getEndedAt());
    assertEquals(
        ExecutionStatus.SUCCEEDED,
        memory.findExecutionsByJobId(owned.getId(), 1, 0).get(0).getStatus());
    assertEquals(
        ExecutionStatus.RUNNING,
        memory.findLatestExecution(other.getId()).orElseThrow().getStatus());
    assertEquals(
        ExecutionStatus.RUNNING,
        memory.findLatestExecution(unclaimed.getId()).orElseThrow().getStatus());
  }

  @Test
  void terminalizationAndRevivalAdvanceTheSecondVersionOnce() {
    var job = memory.create(new JobEntity());
    assertTrue(memory.tryPickUpJob(job.getId(), "worker"));
    var running = memory.findById(job.getId()).orElseThrow();

    assertTrue(memory.markJobFailedTerminal(job.getId(), "failure", 1, running.getClaimSeq()));
    var failed = memory.findById(job.getId()).orElseThrow();
    assertEquals(running.getRowVersion() + 1, failed.getRowVersion());
    assertThrows(RatchetOptimisticLockException.class, () -> memory.save(running));

    assertTrue(memory.resetFailedToPending(job.getId()));
    var pending = memory.findById(job.getId()).orElseThrow();
    assertEquals(failed.getRowVersion() + 1, pending.getRowVersion());
    assertThrows(RatchetOptimisticLockException.class, () -> memory.save(failed));

    int oldVersion = pending.getRowVersion();
    pending.setStatus(JobStatus.CANCELED);
    assertEquals(oldVersion + 1, memory.save(pending).getRowVersion());
  }

  private JobEntity failedJob(Instant schedule, Instant started, JobPriority priority) {
    var job = new JobEntity();
    job.setStatus(JobStatus.FAILED);
    job.setJobType(JobExecutionType.SINGLE);
    job.setScheduledTime(schedule);
    job.setExecutionStartTime(started);
    job.setPriority(priority);
    return memory.create(job);
  }

  private JobEntity pendingJob(JobExecutionType type, Instant schedule, JobPriority priority) {
    var job = new JobEntity();
    job.setJobType(type);
    job.setScheduledTime(schedule);
    job.setPriority(priority);
    return memory.create(job);
  }

  @Test
  void startupOrphanRecoveryMatchesTheExactClaimOwner() {
    var job = memory.create(new JobEntity());
    var other = memory.create(new JobEntity());
    String historical = "worker ";
    assertTrue(memory.tryPickUpJob(job.getId(), historical));
    assertTrue(memory.tryPickUpJob(other.getId(), "worker"));
    var stored = memory.findById(job.getId()).orElseThrow();
    assertEquals(historical, stored.getPickedBy());
    assertFalse(memory.resetRunningJob(job.getId(), "worker", stored.getClaimSeq()));

    assertEquals(
        new OrphanRecovery(1, 1, 0, List.of()), memory.resetOrphanJobsForNode(historical, 2, 10));
    assertEquals(JobStatus.PENDING, memory.getJobStatus(job.getId()));
    assertEquals(JobStatus.RUNNING, memory.getJobStatus(other.getId()));
    assertEquals(0, memory.resetRunningJobs(historical));
    assertEquals(1, memory.resetRunningJobs("worker"));
  }

  @Test
  void batchClaimsPreserveTheSuppliedOwner() {
    var job =
        pendingJob(JobExecutionType.SINGLE, Instant.now().minusSeconds(1), JobPriority.NORMAL);
    var claims = memory.claimNextBatch(1, "worker ");

    assertEquals(List.of(job.getId()), claims.stream().map(JobEntity::getId).toList());
    assertEquals("worker ", memory.findById(job.getId()).orElseThrow().getPickedBy());
  }

  @Test
  void heartbeatLookupAndRemovalDistinguishPaddedOwners() {
    Instant older = Instant.parse("2020-01-01T09:00:00Z");
    Instant newer = older.plusSeconds(1);
    memory.upsertHeartbeat("worker ", older);
    memory.upsertHeartbeat("worker", newer);

    assertEquals(older, memory.findNodeById("worker ").orElseThrow().getLastHeartbeat());
    assertEquals(newer, memory.findNodeById("worker").orElseThrow().getLastHeartbeat());
    assertEquals(0, memory.deleteInactiveNodesByIds(List.of(" worker")));
    assertEquals(1, memory.deleteInactiveNodesByIds(List.of("worker ")));
    assertTrue(memory.findNodeById("worker ").isEmpty());
    assertTrue(memory.findNodeById("worker").isPresent());
    assertThrows(IllegalArgumentException.class, () -> memory.findNodeById("\u3000"));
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
        keyId,
        null);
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

  @Test
  void clockedAuditPagesAndDeletesOnlyLiveJobLines() {
    var audit = new ClockedAuditStore(memory);
    var id = memory.create(new JobEntity()).getId();
    var now = Instant.now();
    var first = new JobLogEntity(id, now, JobLogEntity.LogLevel.INFO, "first");
    first.setId(new UUID(0, -1));
    var last = new JobLogEntity(id, now, JobLogEntity.LogLevel.INFO, "last");
    last.setId(new UUID(Long.MIN_VALUE, 0));
    var missing = new JobLogEntity(UUID.randomUUID(), now, JobLogEntity.LogLevel.INFO, "missing");
    assertEquals(2, audit.appendLogs(List.of(last, missing, first)));
    assertEquals(2, audit.appendLogs(List.of(first, last)));
    assertEquals(2, audit.findLogsByJobId(id, 10, 0).size());
    assertEquals("last", audit.findLogsByJobId(id, 1, 1).get(0).getMessage());
    var empty = new JobLogEntity(id, now.plusSeconds(1), JobLogEntity.LogLevel.INFO, "");
    assertEquals(2, audit.appendLogs(List.of(first, empty)));
    assertEquals("", audit.findLogsByJobId(id, 1, 2).get(0).getMessage());
    assertEquals(3, audit.findLogsByJobId(id, 10, 0).size());
    memory.delete(id);
    assertTrue(audit.findLogsByJobId(id, 2, 0).isEmpty());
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
    void createAndReloadReportGloballyEnabledEncryption() {
      var job = newPendingJob();
      assertFalse(job.isEncryptedPayload());
      var created = memory.create(job);

      var stored = memory.findById(created.getId()).orElseThrow();
      assertTrue(stored.isEncryptedPayload());
      assertEquals(JobEncryption.keyId(true), stored.getEncryptionKeyId());
      assertEquals(stored.isEncryptedPayload(), created.isEncryptedPayload());
      assertEquals(stored.getEncryptionKeyId(), created.getEncryptionKeyId());
      assertEquals(job.getPayload(), stored.getPayload());
      assertEquals(stored.getPayload(), created.getPayload());
    }

    @Test
    void changingScheduleDoesNotReencryptBodyUnderTheNewWriteKey() {
      var job = newPendingJob();
      job.setPayload(
          new JobPayload(
              "example.Main", "run", "(Ljava/lang/String;)V", false, List.of("body"), null));
      memory.create(job);
      var stored = memory.findById(job.getId()).orElseThrow();
      var first = (LocalEncryptionKey) EncryptionHolder.keyProvider().currentKey();
      var rotated = mock(LocalEncryptionKey.class);
      when(rotated.keyId()).thenReturn("rotated");
      when(rotated.material()).thenReturn(first.material());
      var provider = mock(KeyProvider.class);
      when(provider.currentKey()).thenReturn(rotated);
      when(provider.keyById(first.keyId())).thenReturn(first);
      when(provider.keyById(rotated.keyId())).thenReturn(rotated);
      var engine = spy(EncryptionHolder.writeEngine());
      EncryptionHolder.install(List.of(engine), engine.algorithmId(), provider, true);
      stored.setScheduledTime(stored.getScheduledTime().plusSeconds(60));

      memory.save(stored);

      var updated = memory.findById(job.getId()).orElseThrow();
      assertEquals(stored.getScheduledTime(), updated.getScheduledTime());
      assertEquals(job.getPayload(), updated.getPayload());
      assertEquals(first.keyId(), updated.getEncryptionKeyId());
      verify(engine, never()).encrypt(any(), any());
      updated.setParams(Map.of("mutable", "value"));
      memory.save(updated);
      assertEquals(
          Map.of("mutable", "value"), memory.findById(job.getId()).orElseThrow().getParams());
    }

    /**
     * The stored read ranks every protected value, as the production readers do. The body keeps the
     * first key, and the success callback or the two parameters move to the next one, so each order
     * is tried: a removed key decides the read whichever value the read meets first.
     */
    @ParameterizedTest
    @CsvSource({"true, false", "false, false", "true, true", "false, true"})
    void aRemovedKeyOutranksAnOutageWhicheverValueIsReadFirst(
        boolean bodyOffline, boolean inCallback) {
      var job = newPendingJob();
      job.setPayload(
          new JobPayload(
              "example.Main", "run", "(Ljava/lang/String;)V", false, List.of("body"), null));
      memory.create(job);
      var stored = memory.findById(job.getId()).orElseThrow();
      var first = (LocalEncryptionKey) EncryptionHolder.keyProvider().currentKey();
      var next = mock(LocalEncryptionKey.class);
      when(next.keyId()).thenReturn("next");
      when(next.material()).thenReturn(first.material());
      var rotation = mock(KeyProvider.class);
      when(rotation.currentKey()).thenReturn(next);
      when(rotation.keyById(first.keyId())).thenReturn(first);
      when(rotation.keyById(next.keyId())).thenReturn(next);
      var engine = EncryptionHolder.writeEngine();
      EncryptionHolder.install(List.of(engine), engine.algorithmId(), rotation, true);
      if (inCallback) {
        stored.setOnSuccessPayload(
            new JobPayload(
                "example.Main", "done", "(Ljava/lang/String;)V", false, List.of("next"), null));
      } else {
        stored.setParams(Map.of("first", "value", "second", "value"));
      }
      memory.save(stored);

      String offline = bodyOffline ? first.keyId() : next.keyId();
      var keys = mock(KeyProvider.class);
      when(keys.currentKey()).thenReturn(next);
      when(keys.keyById(any()))
          .thenAnswer(
              call -> {
                String keyId = call.getArgument(0);
                throw keyId.equals(offline)
                    ? new KeyProviderUnavailableException("The key service is down")
                    : new KeyNotFoundException(keyId);
              });
      EncryptionHolder.install(List.of(engine), engine.algorithmId(), keys, true);

      var read =
          assertInstanceOf(
              StoredJob.Undecodable.class, memory.findStoredJob(job.getId()).orElseThrow());
      assertInstanceOf(KeyNotFoundException.class, read.cause());
      assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(read.cause()));
    }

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
