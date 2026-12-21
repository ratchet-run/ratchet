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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Type;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.SerializableBinaryOperator;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.core.internal.DeadLetterService;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.WorkflowCompletionPlan;
import run.ratchet.ri.core.internal.WorkflowScheduler;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.TargetLookup;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.AfterCommitRegistrar.Result;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.ChildResult;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.JobTerminalStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;

class BatchFoldTest {
  private final JobStore store = mock(JobStore.class);
  private final BatchStore batches = mock(BatchStore.class);
  private final JobCrudStore jobs = mock(JobCrudStore.class);
  private final JobTerminalStore terminal = mock(JobTerminalStore.class);
  private final WorkflowScheduler workflow = mock(WorkflowScheduler.class);
  private final ClassPolicy policy = mock(ClassPolicy.class);
  private final ExecutorProvider executor = mock(ExecutorProvider.class);
  private final ExecutorService pool = mock(ExecutorService.class);
  private final PollerScheduler poller = mock(PollerScheduler.class);
  private final PayloadSerializer serializer = new JsonbTestPayloadSerializer();
  private final UUID id = UUID.randomUUID();
  private final UUID child = UUID.randomUUID();
  private final BatchEntity batch = new BatchEntity();
  private final ArgumentCaptor<JobEntity> completed = ArgumentCaptor.forClass(JobEntity.class);
  private final JobEntity parent = new JobEntity();
  private final MutableClock clock =
      new MutableClock(Instant.parse("2026-11-10T00:00:00Z"), ZoneOffset.UTC);
  private BatchService service;

  @BeforeEach
  void setup() {
    parent.setId(id);
    parent.setStatus(JobStatus.PENDING);
    parent.setJobType(JobExecutionType.BATCH_PARENT);
    parent.setCreatedAt(clock.instant().minusMillis(1_234));
    batch.setId(id);
    batch.setTotalItems(1);
    batch.setCompletedItems(1);
    setCombiner(Long::sum);
    when(batches.findBatchById(id)).thenReturn(Optional.of(batch));
    when(jobs.findMetadataById(id)).thenAnswer(call -> Optional.of(JobMetadata.copyOf(parent)));
    when(batches.claimFold(eq(id), any(), any())).thenReturn(true);
    when(batches.findSucceededChildResults(id, null, 500))
        .thenReturn(List.of(new ChildResult(child, "7", "java.lang.Long")));
    when(batches.findSucceededChildResults(id, child, 500)).thenReturn(List.of());
    when(workflow.planCompletion(completed.capture(), eq(false), any()))
        .thenReturn(WorkflowCompletionPlan.empty());
    when(workflow.planCompletion(completed.capture(), eq(false)))
        .thenReturn(WorkflowCompletionPlan.empty());
    when(terminal.commitCompletion(any())).thenReturn(JobCompletionResult.joined(null));
    when(executor.getJobExecutor()).thenReturn(pool);
    service =
        new BatchService(
            batches,
            jobs,
            mock(JobBatchStatusStore.class),
            terminal,
            mock(MetricsCollector.class),
            mock(InternalEventPublisher.class),
            mock(DeadLetterService.class),
            workflow,
            policy,
            mock(BeanResolver.class),
            clock,
            action -> Result.NO_ACTIVE_TRANSACTION,
            new BatchCompletionTransaction(),
            serializer);
    service.configureFold(
        executor, RatchetOptions.defaults(), poller, new DefaultErrorSanitizer(), store);
  }

  @Test
  void missingConditionLeavesFoldUnclaimed() {
    when(workflow.findMissingConditionTarget(id))
        .thenReturn(
            Optional.of(
                new TargetLookup(
                    TargetLookup.Status.MISSING_CLASS, new SecurityException("missing"))));
    when(store.getDatabaseTime()).thenReturn(clock.instant());
    when(store.markMissingTarget(id, clock.instant())).thenReturn(true);
    service.fold(id);
    verify(store).markMissingTarget(id, clock.instant());
    verify(batches, never()).claimFold(any(), any(), any());
    verify(batches, never()).findSucceededChildResults(any(), any(), anyInt());
    assertEquals(JobStatus.PENDING, parent.getStatus());
  }

  @Test
  void successfulFoldPersistsCombinedValue() {
    service.fold(id);
    var plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(terminal).commitCompletion(plan.capture());
    assertEquals(JobStatus.SUCCEEDED, plan.getValue().terminalStatus());
    assertEquals("7", plan.getValue().resultJson());
    verify(workflow).planCompletion(completed.getValue(), false, 7L);
  }

  @Test
  void foldCompletesWithPlainTextThatLooksEncrypted() {
    String type = String.class.getName();
    SerializableBinaryOperator<String> combiner = BatchFoldTest::combineText;
    batch.setReducer(
        serializer.serialize(
            new BatchReducer.Stored(JobPayloadFactory.fromLambda(combiner), "start:", type)));
    when(policy.isAllowed(BatchFoldTest.class.getName())).thenReturn(true);
    String stored =
        PayloadEncryptor.encryptJsonColumn(
            "\"rcph:e:_w==\"", false, EncryptionTarget.rowBound(ProtectedSurface.RESULT, child));
    when(batches.findSucceededChildResults(id, null, 500))
        .thenReturn(List.of(new ChildResult(child, stored, type)));

    service.fold(id);

    var plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(terminal).commitCompletion(plan.capture());
    assertEquals(JobStatus.SUCCEEDED, plan.getValue().terminalStatus());
    assertEquals("\"start:rcph:e:_w==\"", plan.getValue().resultJson());
  }

  public static String combineText(String left, String right) {
    return left + right;
  }

  @Test
  void foldRenewsItsClaimAfterHalfTheTimeout() {
    Instant start = clock.instant();
    UUID secondChild = UUID.randomUUID();
    batch.setTotalItems(2);
    batch.setCompletedItems(2);
    when(batches.findSucceededChildResults(id, null, 500))
        .thenAnswer(
            call -> {
              clock.advance(Duration.ofMinutes(3));
              return List.of(new ChildResult(child, "7", "java.lang.Long"));
            });
    when(batches.findSucceededChildResults(id, child, 500))
        .thenReturn(List.of(new ChildResult(secondChild, "5", "java.lang.Long")));
    when(batches.findSucceededChildResults(id, secondChild, 500)).thenReturn(List.of());

    service.fold(id);

    verify(batches).claimFold(id, start, start.minus(Duration.ofMinutes(5)));
    verify(batches).claimFold(id, start.plus(Duration.ofMinutes(3)), start.plusMillis(1));
    verify(batches, times(2)).claimFold(any(), any(), any());
    var plan = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(terminal).commitCompletion(plan.capture());
    assertEquals("12", plan.getValue().resultJson());
  }

  @Test
  void foldStopsWhenRenewalFails() {
    UUID secondChild = UUID.randomUUID();
    batch.setTotalItems(2);
    batch.setCompletedItems(2);
    when(batches.claimFold(eq(id), any(), any())).thenReturn(true, false);
    when(batches.findSucceededChildResults(id, null, 500))
        .thenAnswer(
            call -> {
              clock.advance(Duration.ofMinutes(3));
              return List.of(new ChildResult(child, "7", "java.lang.Long"));
            });
    when(batches.findSucceededChildResults(id, child, 500))
        .thenReturn(List.of(new ChildResult(secondChild, "5", "java.lang.Long")));
    when(batches.findSucceededChildResults(id, secondChild, 500)).thenReturn(List.of());

    service.fold(id);

    verify(batches, times(2)).claimFold(any(), any(), any());
    verifyNoInteractions(terminal);
    verify(batches, never()).findSucceededChildResults(id, secondChild, 500);
  }

  @Test
  void allCompletionPathsScheduleFold() {
    service.afterChildCompletion(new BatchProgress(id, 1, 1, 0, null));
    service.completeIfFinished(id);
    when(batches.findRecoverableBatchIds(100)).thenReturn(List.of(id));
    when(batches.findBatchesByIds(List.of(id))).thenReturn(List.of(batch));
    when(jobs.findMetadataByIds(List.of(id))).thenReturn(List.of(JobMetadata.copyOf(parent)));
    service.recoverStuckBatches();
    verify(pool, times(3)).submit(any(Runnable.class));
    verifyNoInteractions(terminal);
  }

  @Test
  void rejectedExecutorSubmissionLeavesBatchToRecovery() {
    when(pool.submit(any(Runnable.class))).thenThrow(new RejectedExecutionException("stopping"));
    assertDoesNotThrow(() -> service.scheduleFold(id));
    verifyNoInteractions(terminal);
  }

  @Test
  void failedChildrenCompleteInline() {
    batch.setCompletedItems(0);
    batch.setFailedItems(1);
    service.afterChildCompletion(new BatchProgress(id, 1, 0, 1, null));
    verify(terminal).commitCompletion(any());
    verify(pool, never()).submit(any(Runnable.class));
  }

  @Test
  void pausedParentAndRefusedClaimCannotFold() {
    parent.setStatus(JobStatus.PAUSED);
    service.fold(id);
    verify(batches, never()).claimFold(any(), any(), any());
    parent.setStatus(JobStatus.PENDING);
    when(batches.claimFold(any(), any(), any())).thenReturn(false);
    service.fold(id);
    verifyNoInteractions(terminal);
  }

  @Test
  void missingNullAndTruncatedPartialsFail() {
    for (ChildResult value :
        List.of(
            new ChildResult(child, null, "java.lang.Long"),
            new ChildResult(child, "null", "java.lang.Long"),
            new ChildResult(
                child, "{\"_truncated\":true}", SerializedJobResult.TRUNCATED_RESULT_TYPE))) {
      when(batches.findSucceededChildResults(id, null, 500)).thenReturn(List.of(value));
      service.fold(id);
      assertEquals(JobStatus.FAILED, completed.getValue().getStatus());
      assertTrue(completed.getValue().getLastError().contains(child.toString()));
    }
  }

  @Test
  void ordinaryTruncationShapedPartialReachesCombiner() {
    String type = "java.util.Map<java.lang.String,java.lang.Boolean>";
    SerializableBinaryOperator<Map<String, Boolean>> combiner = BatchFoldTest::takePartial;
    batch.setReducer(
        serializer.serialize(
            new BatchReducer.Stored(JobPayloadFactory.fromLambda(combiner), Map.of(), type)));
    when(policy.isAllowed(BatchFoldTest.class.getName())).thenReturn(true);
    when(batches.findSucceededChildResults(id, null, 500))
        .thenReturn(List.of(new ChildResult(child, "{\"_truncated\":true}", type)));
    service.fold(id);
    var completion = ArgumentCaptor.forClass(JobCompletionPlan.class);
    verify(terminal).commitCompletion(completion.capture());
    assertEquals(JobStatus.SUCCEEDED, completion.getValue().terminalStatus());
    verify(workflow).planCompletion(completed.getValue(), false, Map.of("_truncated", true));
  }

  public static Map<String, Boolean> takePartial(
      Map<String, Boolean> acc, Map<String, Boolean> child) {
    return child;
  }

  @Test
  void rowMismatchDefersOnceThenFails() {
    when(batches.findSucceededChildResults(id, null, 500)).thenReturn(List.of());
    service.fold(id);
    verifyNoInteractions(terminal);
    service.fold(id);
    assertEquals(JobStatus.FAILED, completed.getValue().getStatus());
    assertTrue(completed.getValue().getLastError().contains("count mismatch"));
  }

  @Test
  void transientReadsDefer() {
    when(batches.findSucceededChildResults(id, null, 500))
        .thenThrow(new RatchetTransientStoreException("busy"));
    service.fold(id);
    verifyNoInteractions(terminal);
  }

  @Test
  void keyOutageAndFutureEnvelopeDefer() {
    when(batches.findSucceededChildResults(id, null, 500))
        .thenThrow(
            new KeyProviderUnavailableException("offline", new IllegalStateException("network")));
    service.fold(id);
    verifyNoInteractions(terminal);
    doThrow(new UnsupportedEnvelopeVersionException(99, 1))
        .when(batches)
        .findSucceededChildResults(id, null, 500);
    service.fold(id);
    verifyNoInteractions(terminal);
  }

  @Test
  void permanentCryptoFailuresFailBatch() {
    for (RuntimeException failure :
        List.of(
            new PayloadDecryptionException("bad ciphertext"),
            new KeyNotFoundException("missing key"))) {
      doThrow(failure).when(batches).findSucceededChildResults(id, null, 500);
      service.fold(id);
      assertEquals(JobStatus.FAILED, completed.getValue().getStatus());
      assertTrue(completed.getValue().getLastError().contains(failure.getClass().getSimpleName()));
    }
  }

  @Test
  void invalidJsonAndOversizedCombinedResultFail() {
    when(batches.findSucceededChildResults(id, null, 500))
        .thenReturn(List.of(new ChildResult(child, "{broken", "java.lang.Long")));
    service.fold(id);
    assertEquals(JobStatus.FAILED, completed.getValue().getStatus());
    service.configureFold(
        executor,
        RatchetOptions.builder().payload(p -> p.maxResultBytes(1L)).build(),
        poller,
        new DefaultErrorSanitizer(),
        store);
    when(batches.findSucceededChildResults(id, null, 500))
        .thenReturn(List.of(new ChildResult(child, "77", "java.lang.Long")));
    service.fold(id);
    assertEquals(JobStatus.FAILED, completed.getValue().getStatus());
    assertTrue(completed.getValue().getLastError().contains("PayloadTooLarge"));
  }

  @Test
  void staleCountersDiscardOutcomeAndNewWorkWakesPoller() {
    when(workflow.planCompletion(any(), eq(false), any()))
        .thenReturn(new WorkflowCompletionPlan(List.of(), List.of(), true));
    service.fold(id);
    verify(poller).wakeup();
    BatchEntity changed = new BatchEntity();
    changed.setTotalItems(2);
    changed.setCompletedItems(1);
    when(batches.findBatchById(id)).thenReturn(Optional.of(batch), Optional.of(changed));
    service.fold(id);
    verify(terminal, times(1)).commitCompletion(any());
  }

  @Test
  void reducingCompletionRequiresAnOutcome() throws Exception {
    var method =
        BatchService.class.getDeclaredMethod(
            "processBatchCompletion", UUID.class, BatchEntity.class, JobMetadata.class);
    method.setAccessible(true);
    var failure =
        assertThrows(
            InvocationTargetException.class,
            () -> method.invoke(service, id, batch, JobMetadata.copyOf(parent)));
    assertTrue(failure.getCause() instanceof IllegalStateException);
  }

  @Test
  void pausedReducingBatchIsLeftAloneByRecoveryAndResumeChecks() {
    parent.setStatus(JobStatus.PAUSED);
    assertDoesNotThrow(
        () -> assertFalse(service.recoverCompletedBatch(id, batch, JobMetadata.copyOf(parent))));
    assertDoesNotThrow(() -> assertFalse(service.completeIfFinished(id)));
    verify(pool, never()).submit(any(Runnable.class));
    verifyNoInteractions(terminal);
  }

  @Test
  void errorWhileDeserializingPartialFailsBatch() {
    var throwing = mock(PayloadSerializer.class);
    when(throwing.serialize(any())).thenAnswer(call -> serializer.serialize(call.getArgument(0)));
    when(throwing.deserialize(any(String.class), any(Class.class)))
        .thenAnswer(
            call ->
                serializer.deserialize(call.<String>getArgument(0), call.<Class<?>>getArgument(1)));
    when(throwing.deserialize(any(String.class), any(Type.class)))
        .thenThrow(new NoClassDefFoundError("example/Missing"));
    service =
        new BatchService(
            batches,
            jobs,
            mock(JobBatchStatusStore.class),
            terminal,
            mock(MetricsCollector.class),
            mock(InternalEventPublisher.class),
            mock(DeadLetterService.class),
            workflow,
            policy,
            mock(BeanResolver.class),
            clock,
            action -> Result.NO_ACTIVE_TRANSACTION,
            new BatchCompletionTransaction(),
            throwing);
    service.configureFold(
        executor, RatchetOptions.defaults(), poller, new DefaultErrorSanitizer(), store);

    service.fold(id);

    assertEquals(JobStatus.FAILED, completed.getValue().getStatus());
    assertTrue(completed.getValue().getLastError().contains("NoClassDefFoundError"));
  }

  @Test
  void throwingCombinerFailsBatch() {
    when(policy.isAllowed(BatchFoldTest.class.getName())).thenReturn(true);
    setCombiner(BatchFoldTest::broken);
    service.fold(id);
    assertEquals(JobStatus.FAILED, completed.getValue().getStatus());
    assertTrue(completed.getValue().getLastError().contains("broken reducer"));
    assertFalse(completed.getValue().getLastError().contains("s3cret"));
  }

  @Test
  void emptyBatchUsesIdentityWithoutCallingCombiner() {
    batch.setTotalItems(0);
    batch.setCompletedItems(0);
    service.completeEmptyBatch(id, batch);
    assertEquals("0", completed.getValue().getJobResult());
    verify(batches, never()).findSucceededChildResults(any(), any(), anyInt());
  }

  private void setCombiner(SerializableBinaryOperator<Long> combiner) {
    batch.setReducer(
        serializer.serialize(
            new BatchReducer.Stored(JobPayloadFactory.fromLambda(combiner), 0L, "java.lang.Long")));
  }

  private static class MutableClock extends Clock {
    private Instant instant;
    private final ZoneId zone;

    private MutableClock(Instant instant, ZoneId zone) {
      this.instant = instant;
      this.zone = zone;
    }

    private void advance(Duration duration) {
      instant = instant.plus(duration);
    }

    @Override
    public ZoneId getZone() {
      return zone;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return new MutableClock(instant, zone);
    }

    @Override
    public Instant instant() {
      return instant;
    }
  }

  public static Long broken(Long a, Long b) {
    throw new IllegalStateException("broken reducer password=s3cret");
  }
}
