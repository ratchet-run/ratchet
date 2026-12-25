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
package run.ratchet.ri.core;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.transaction.Transactional;
import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.core.internal.ExecutionObserver;
import run.ratchet.ri.core.internal.JobPayloadInvoker;
import run.ratchet.ri.core.internal.LifecycleCallbackInvoker;
import run.ratchet.ri.core.internal.PostExecutionHandler;
import run.ratchet.ri.core.internal.PreExecutionValidator;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobStore;

@ExtendWith(MockitoExtension.class)
class RetryBufferManagerTest {

  @Mock private PostExecutionHandler lifecycleFacade;
  @Mock private JobBatchStatusStore jobBatchStatusStore;
  @Mock private NodeIdentityProvider nodeIdentityProvider;

  @Mock private JobStore jobStore;
  @Mock private PreExecutionValidator validator;
  @Mock private JobPayloadInvoker payloadInvoker;
  @Mock private PayloadSerializer serializer;
  @Mock private ExecutionObserver observer;

  private RetryBufferManager manager;

  private static JobEntity job(
      long id, JobExecutionType type, JobPriority priority, Instant scheduledTime) {
    JobEntity j = new JobEntity();
    j.setId(new UUID(0L, id));
    j.setJobType(type);
    j.setPriority(priority);
    j.setScheduledTime(scheduledTime);
    return j;
  }

  private static JobEntity standardJob(long id) {
    return job(id, JobExecutionType.SINGLE, JobPriority.NORMAL, Instant.now());
  }

  @BeforeEach
  void setUp() {
    JobStateManager jobStateManager =
        new JobStateManager(jobBatchStatusStore, nodeIdentityProvider);
    manager =
        new RetryBufferManager(
            jobStateManager,
            lifecycleFacade,
            jobStore,
            new LifecycleCallbackInvoker(
                validator,
                payloadInvoker,
                serializer,
                observer,
                Clock.systemUTC(),
                new DefaultErrorSanitizer(),
                ctx -> new JBossLoggingJobLogger(ctx.jobId())));
  }

  private void fillToHardCap() {
    for (int i = 0; i < RetryBufferManager.HARD_CAP_PER_TYPE; i++) {
      assertTrue(manager.forceOffer(standardJob(i)));
    }
  }

  @Test
  void forceOffer_atHardCap_runsOnFailureWithOverflowAfterDlqTransition() throws Exception {
    fillToHardCap();
    JobEntity entity = standardJob(9999);
    entity.setStatus(JobStatus.FAILED);
    entity.setOnFailurePayload(
        new JobPayload(
            "Target",
            "onFailure",
            "(Lrun/ratchet/api/JobContext;Ljava/lang/Throwable;)V",
            true,
            Arrays.asList(null, null),
            List.of(0, 1)));
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), nullable(Integer.class)))
        .thenReturn(true);
    when(jobStore.findById(entity.getId())).thenReturn(Optional.of(entity));
    when(payloadInvoker.materializeArguments(any(), any())).thenAnswer(inv -> inv.getArgument(0));

    assertFalse(manager.forceOffer(entity));

    ArgumentCaptor<JobPayload> invoked = ArgumentCaptor.forClass(JobPayload.class);
    var order = inOrder(lifecycleFacade, jobStore, payloadInvoker);
    order
        .verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(any(), any(), nullable(Integer.class));
    order.verify(jobStore).findById(entity.getId());
    order.verify(payloadInvoker).materializeArguments(any(), any());
    order.verify(payloadInvoker).invoke(invoked.capture());
    verify(payloadInvoker).invoke(any());
    assertTrue(invoked.getValue().args().get(0) instanceof JobContext);
    assertTrue(invoked.getValue().args().get(1) instanceof IllegalStateException);
    assertTrue(
        ((Throwable) invoked.getValue().args().get(1))
            .getMessage()
            .contains("Retry buffer hard cap exceeded"));
  }

  @Test
  void forceOffer_atHardCap_lostDlqRaceSkipsOnFailure() throws Exception {
    fillToHardCap();
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), nullable(Integer.class)))
        .thenReturn(false);

    assertFalse(manager.forceOffer(standardJob(9999)));

    verify(jobStore, never()).findById(any());
    verify(payloadInvoker, never()).invoke(any());
  }

  @Test
  void forceOffer_atHardCap_callbackFailureDoesNotRebufferClaim() {
    fillToHardCap();
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(any(), any(), nullable(Integer.class)))
        .thenReturn(true);
    when(jobStore.findById(any())).thenThrow(new RuntimeException("load failed"));

    assertFalse(manager.forceOffer(standardJob(9999)));
    assertEquals(RetryBufferManager.HARD_CAP_PER_TYPE, manager.totalSize());
  }

  @Test
  void offer_underCapacity_returnsTrue() {
    assertTrue(manager.offer(standardJob(1L)));
  }

  @Test
  void flushOnShutdown_hasNoEnclosingTransaction() throws Exception {
    assertNull(RetryBufferManager.class.getAnnotation(Transactional.class));

    // Each claim is reset in its own transaction via JobStateManager. A method-level
    // @Transactional here would let one failed reset roll back every successful one.
    Method flushOnShutdown = RetryBufferManager.class.getMethod("flushOnShutdown");
    assertNull(flushOnShutdown.getAnnotation(Transactional.class));
  }

  @Test
  void offer_atCapacity_returnsFalse() {
    for (int i = 0; i < RetryBufferManager.MAX_BUFFER_SIZE_PER_TYPE; i++) {
      assertTrue(manager.offer(standardJob(i)));
    }

    assertFalse(manager.offer(standardJob(9999L)));
  }

  @Test
  void totalSize_aggregatesAllJobTypes() {
    manager.offer(job(1L, JobExecutionType.SINGLE, JobPriority.NORMAL, Instant.now()));
    manager.offer(job(2L, JobExecutionType.BATCH_CHILD, JobPriority.NORMAL, Instant.now()));
    manager.offer(job(3L, JobExecutionType.CHAIN_STEP, JobPriority.NORMAL, Instant.now()));

    assertEquals(3, manager.totalSize());
  }

  @Test
  void pollFromBuffer_highPriorityBeforeNormal() {
    Instant now = Instant.now();
    manager.offer(job(1L, JobExecutionType.SINGLE, JobPriority.NORMAL, now));
    manager.offer(job(2L, JobExecutionType.SINGLE, JobPriority.HIGH, now));

    RetryBufferManager.BufferedClaim first = manager.pollFromBuffer(JobExecutionType.SINGLE);
    assertNotNull(first);
    assertEquals(new UUID(0L, 2L), first.jobId());

    RetryBufferManager.BufferedClaim second = manager.pollFromBuffer(JobExecutionType.SINGLE);
    assertNotNull(second);
    assertEquals(new UUID(0L, 1L), second.jobId());
  }

  @Test
  void pollFromBuffer_samePriority_orderedByScheduledTime() {
    Instant earlier = Instant.parse("2025-01-01T00:00:00Z");
    Instant later = Instant.parse("2025-01-01T01:00:00Z");

    manager.offer(job(1L, JobExecutionType.SINGLE, JobPriority.NORMAL, later));
    manager.offer(job(2L, JobExecutionType.SINGLE, JobPriority.NORMAL, earlier));

    RetryBufferManager.BufferedClaim first = manager.pollFromBuffer(JobExecutionType.SINGLE);
    assertNotNull(first);
    assertEquals(new UUID(0L, 2L), first.jobId(), "Earlier scheduled job should be polled first");
  }

  @Test
  void pollBatchFromBuffer_respectsLimitAndPriorityOrder() {
    Instant now = Instant.parse("2025-01-01T00:00:00Z");
    manager.offer(job(1L, JobExecutionType.SINGLE, JobPriority.NORMAL, now.plusSeconds(20)));
    manager.offer(job(2L, JobExecutionType.SINGLE, JobPriority.HIGH, now.plusSeconds(30)));
    manager.offer(job(3L, JobExecutionType.SINGLE, JobPriority.HIGH, now.plusSeconds(10)));

    List<RetryBufferManager.BufferedClaim> claims =
        manager.pollBatchFromBuffer(JobExecutionType.SINGLE, 2);

    assertEquals(2, claims.size());
    assertEquals(new UUID(0L, 3L), claims.get(0).jobId());
    assertEquals(new UUID(0L, 2L), claims.get(1).jobId());
    assertEquals(1, manager.totalSize());
  }

  @Test
  void pollBatchFromBuffer_withExecutionTargetFilterSkipsAndKeepsUnmatchedClaims() {
    Instant now = Instant.parse("2025-01-01T00:00:00Z");
    JobEntity platform = job(1L, JobExecutionType.SINGLE, JobPriority.HIGH, now);
    platform.setExecutionTarget(ExecutorTargets.PLATFORM);
    JobEntity virtual = job(2L, JobExecutionType.SINGLE, JobPriority.NORMAL, now.plusSeconds(10));
    virtual.setExecutionTarget(ExecutorTargets.VIRTUAL);
    JobEntity inherited = job(3L, JobExecutionType.SINGLE, JobPriority.LOW, now.plusSeconds(20));

    manager.offer(platform);
    manager.offer(virtual);
    manager.offer(inherited);

    List<RetryBufferManager.BufferedClaim> claims =
        manager.pollBatchFromBuffer(
            JobExecutionType.SINGLE,
            ExecutionTargetFilter.matching(List.of(ExecutorTargets.VIRTUAL), true),
            2);

    assertEquals(2, claims.size());
    assertEquals(new UUID(0L, 2L), claims.get(0).jobId());
    assertEquals(new UUID(0L, 3L), claims.get(1).jobId());
    assertEquals(1, manager.totalSize());
    assertEquals(
        new UUID(0L, 1L),
        manager.pollFromBuffer(JobExecutionType.SINGLE).jobId(),
        "unmatched platform claim should remain buffered");
  }

  @Test
  void pollBatchFromBuffer_withExclusionFilterKeepsRegisteredPoolClaims() {
    Instant now = Instant.parse("2025-01-01T00:00:00Z");
    JobEntity virtual = job(1L, JobExecutionType.SINGLE, JobPriority.HIGH, now);
    virtual.setExecutionTarget(ExecutorTargets.VIRTUAL);
    JobEntity platform = job(2L, JobExecutionType.SINGLE, JobPriority.NORMAL, now.plusSeconds(10));
    platform.setExecutionTarget(ExecutorTargets.PLATFORM);
    JobEntity unknown = job(3L, JobExecutionType.SINGLE, JobPriority.NORMAL, now.plusSeconds(20));
    unknown.setExecutionTarget("unknown");

    manager.offer(virtual);
    manager.offer(platform);
    manager.offer(unknown);

    List<RetryBufferManager.BufferedClaim> claims =
        manager.pollBatchFromBuffer(
            JobExecutionType.SINGLE,
            ExecutionTargetFilter.excluding(List.of(ExecutorTargets.VIRTUAL), false),
            2);

    assertEquals(2, claims.size());
    assertEquals(new UUID(0L, 2L), claims.get(0).jobId());
    assertEquals(new UUID(0L, 3L), claims.get(1).jobId());
    assertEquals(1, manager.totalSize());
    assertEquals(
        new UUID(0L, 1L),
        manager.pollFromBuffer(JobExecutionType.SINGLE).jobId(),
        "virtual claim should remain buffered for the virtual pool");
  }

  @Test
  void pollBatchFromBuffer_nonPositiveLimitReturnsEmptyList() {
    manager.offer(standardJob(1L));

    assertTrue(manager.pollBatchFromBuffer(JobExecutionType.SINGLE, 0).isEmpty());
    assertTrue(manager.pollBatchFromBuffer(JobExecutionType.SINGLE, -10).isEmpty());
    assertEquals(1, manager.totalSize());
  }

  @Test
  void getBuffer_returnsUnmodifiableSnapshotOfExistingBuffer() {
    manager.offer(standardJob(1L));

    Collection<RetryBufferManager.BufferedClaim> buffer =
        manager.getBuffer(JobExecutionType.SINGLE);

    assertEquals(1, buffer.size());
    assertThrows(
        UnsupportedOperationException.class,
        () -> buffer.add(RetryBufferManager.BufferedClaim.from(standardJob(2L))));

    manager.pollFromBuffer(JobExecutionType.SINGLE);

    assertEquals(1, buffer.size());
    assertTrue(manager.getBuffer(JobExecutionType.SINGLE).isEmpty());
  }

  @Test
  void getBuffer_unknownTypeReturnsEmptyCollection() {
    assertTrue(manager.getBuffer(null).isEmpty());
  }

  @Test
  void isBufferEmpty_emptyBuffer_returnsTrue() {
    assertTrue(manager.isBufferEmpty(JobExecutionType.SINGLE));
  }

  @Test
  void isBufferEmpty_nonEmptyBuffer_returnsFalse() {
    manager.offer(standardJob(1L));
    assertFalse(manager.isBufferEmpty(JobExecutionType.SINGLE));
  }

  @Test
  void forceOffer_bypassesNormalLimit() {
    for (int i = 0; i < RetryBufferManager.MAX_BUFFER_SIZE_PER_TYPE; i++) {
      manager.offer(standardJob(i));
    }

    assertFalse(manager.offer(standardJob(9998L)));
    assertTrue(manager.forceOffer(standardJob(9999L)));
    assertEquals(RetryBufferManager.MAX_BUFFER_SIZE_PER_TYPE + 1, manager.totalSize());
  }

  @Test
  void forceOffer_atHardCap_movesToDlq() {
    for (int i = 0; i < RetryBufferManager.HARD_CAP_PER_TYPE; i++) {
      manager.forceOffer(standardJob(i));
    }

    JobEntity overflow = standardJob(99999L);
    overflow.setAttempts(3);
    assertFalse(manager.forceOffer(overflow));
    ArgumentCaptor<JobEntity> dlqJob = ArgumentCaptor.forClass(JobEntity.class);
    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            dlqJob.capture(), any(IllegalStateException.class), nullable(Integer.class));
    assertEquals(3, dlqJob.getValue().getAttempts());
  }

  @Test
  void forceOffer_batchChildAtHardCapPreservesParentAndUpdatesBatchProgress() {
    for (int i = 0; i < RetryBufferManager.HARD_CAP_PER_TYPE; i++) {
      manager.forceOffer(
          job(i, JobExecutionType.BATCH_CHILD, JobPriority.NORMAL, Instant.EPOCH.plusSeconds(i)));
    }
    UUID parentId = UUID.randomUUID();
    JobEntity overflow =
        job(99999L, JobExecutionType.BATCH_CHILD, JobPriority.NORMAL, Instant.now());
    overflow.setDependsOn(parentId);
    overflow.setAttempts(4);
    when(lifecycleFacade.moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(IllegalStateException.class), nullable(Integer.class)))
        .thenReturn(true);

    assertFalse(manager.forceOffer(overflow));

    ArgumentCaptor<JobEntity> dlqJob = ArgumentCaptor.forClass(JobEntity.class);
    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            dlqJob.capture(), any(IllegalStateException.class), nullable(Integer.class));
    assertEquals(parentId, dlqJob.getValue().getDependsOn());
    assertEquals(4, dlqJob.getValue().getAttempts());
  }

  @Test
  void forceOffer_batchChildBookkeepingFailureRollsBackAndKeepsClaimBuffered() {
    for (int i = 0; i < RetryBufferManager.HARD_CAP_PER_TYPE; i++) {
      manager.forceOffer(
          job(i, JobExecutionType.BATCH_CHILD, JobPriority.NORMAL, Instant.EPOCH.plusSeconds(i)));
    }
    UUID parentId = UUID.randomUUID();
    JobEntity overflow =
        job(99999L, JobExecutionType.BATCH_CHILD, JobPriority.NORMAL, Instant.now());
    overflow.setDependsOn(parentId);
    doThrow(new IllegalStateException("batch store unavailable"))
        .when(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(IllegalStateException.class), nullable(Integer.class));

    assertTrue(manager.forceOffer(overflow));

    assertEquals(RetryBufferManager.HARD_CAP_PER_TYPE + 1, manager.totalSize());
    assertTrue(
        manager.getBuffer(JobExecutionType.BATCH_CHILD).stream()
            .anyMatch(
                claim ->
                    overflow.getId().equals(claim.jobId()) && parentId.equals(claim.dependsOn())));
  }

  @Test
  void forceOffer_atHardCap_dlqFailureKeepsClaimBuffered() {
    for (int i = 0; i < RetryBufferManager.HARD_CAP_PER_TYPE; i++) {
      manager.forceOffer(standardJob(i));
    }
    doThrow(new RuntimeException("dlq unavailable"))
        .when(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(IllegalStateException.class), nullable(Integer.class));

    JobEntity overflow = standardJob(99999L);
    assertTrue(manager.forceOffer(overflow));

    verify(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(IllegalStateException.class), nullable(Integer.class));
    assertEquals(RetryBufferManager.HARD_CAP_PER_TYPE + 1, manager.totalSize());
    assertTrue(
        manager.getBuffer(JobExecutionType.SINGLE).stream()
            .anyMatch(claim -> overflow.getId().equals(claim.jobId())));
  }

  @Test
  void forceOffer_atHardCap_releasesBufferLockBeforeMovingToDlq() throws Exception {
    for (int i = 0; i < RetryBufferManager.HARD_CAP_PER_TYPE; i++) {
      manager.forceOffer(standardJob(i));
    }

    CountDownLatch dlqEntered = new CountDownLatch(1);
    CountDownLatch releaseDlq = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              dlqEntered.countDown();
              assertTrue(releaseDlq.await(5, TimeUnit.SECONDS));
              return true;
            })
        .when(lifecycleFacade)
        .moveToDlqAndHandlePermanentFailure(
            any(JobEntity.class), any(IllegalStateException.class), nullable(Integer.class));

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<Boolean> overflowResult =
          executor.submit(() -> manager.forceOffer(standardJob(99999L)));
      assertTrue(dlqEntered.await(2, TimeUnit.SECONDS));

      Future<Boolean> offerWhileDlqIsBlocked =
          executor.submit(() -> manager.offer(standardJob(100000L)));
      assertFalse(offerWhileDlqIsBlocked.get(500, TimeUnit.MILLISECONDS));

      releaseDlq.countDown();
      assertFalse(overflowResult.get(2, TimeUnit.SECONDS));
    } finally {
      releaseDlq.countDown();
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void flushOnShutdown_resetsJobsToPending() {
    manager.offer(standardJob(1L));
    manager.offer(standardJob(2L));

    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(jobBatchStatusStore.resetRunningJob(new UUID(0L, 1L), "node-1", 0L)).thenReturn(true);
    when(jobBatchStatusStore.resetRunningJob(new UUID(0L, 2L), "node-1", 0L)).thenReturn(true);

    manager.flushOnShutdown();

    verify(jobBatchStatusStore).resetRunningJob(new UUID(0L, 1L), "node-1", 0L);
    verify(jobBatchStatusStore).resetRunningJob(new UUID(0L, 2L), "node-1", 0L);
    assertTrue(manager.isBufferEmpty(JobExecutionType.SINGLE));
  }

  @Test
  void flushOnShutdown_doesNotOverwriteTerminalJobs() {
    manager.offer(standardJob(1L));
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(jobBatchStatusStore.resetRunningJob(new UUID(0L, 1L), "node-1", 0L)).thenReturn(false);

    manager.flushOnShutdown();

    verify(jobBatchStatusStore).resetRunningJob(new UUID(0L, 1L), "node-1", 0L);
    verify(jobBatchStatusStore, never()).resetRunningJob(new UUID(0L, 1L), "other-node", 0L);
    assertTrue(manager.isBufferEmpty(JobExecutionType.SINGLE));
  }

  @Test
  void flushOnShutdown_oneResetFailureDoesNotUndoSuccessfulResets() {
    manager.offer(standardJob(1L));
    manager.offer(standardJob(2L));
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    doThrow(new RuntimeException("store unavailable"))
        .when(jobBatchStatusStore)
        .resetRunningJob(new UUID(0L, 1L), "node-1", 0L);
    when(jobBatchStatusStore.resetRunningJob(new UUID(0L, 2L), "node-1", 0L)).thenReturn(true);

    // A single per-claim failure must not throw; throwing after a partial flush would discard
    // the claims already reset back to PENDING.
    assertDoesNotThrow(manager::flushOnShutdown);

    verify(jobBatchStatusStore).resetRunningJob(new UUID(0L, 1L), "node-1", 0L);
    verify(jobBatchStatusStore).resetRunningJob(new UUID(0L, 2L), "node-1", 0L);

    // Only the failed claim is requeued; the successful reset stays flushed.
    assertEquals(1, manager.totalSize());
    assertTrue(
        manager.getBuffer(JobExecutionType.SINGLE).stream()
            .anyMatch(claim -> new UUID(0L, 1L).equals(claim.jobId())));
    assertFalse(
        manager.getBuffer(JobExecutionType.SINGLE).stream()
            .anyMatch(claim -> new UUID(0L, 2L).equals(claim.jobId())));
  }

  @Test
  void bufferedClaimsKeepTheirOwnerSequence() {
    JobEntity job = new JobEntity();
    job.setId(new UUID(0L, 901L));
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.NORMAL);
    job.setScheduledTime(Instant.now());
    job.setClaimSeq(37L);
    var fromEntity = RetryBufferManager.BufferedClaim.from(job);
    assertEquals(37L, fromEntity.toClaimDto().claimSeq());
    var fromDto = RetryBufferManager.BufferedClaim.from(fromEntity.toClaimDto());
    assertEquals(37L, fromDto.toClaimDto().claimSeq());
    assertTrue(manager.offer(fromDto.toClaimDto()));
    assertEquals(37L, manager.pollFromBuffer(JobExecutionType.SINGLE).toClaimDto().claimSeq());
  }
}
