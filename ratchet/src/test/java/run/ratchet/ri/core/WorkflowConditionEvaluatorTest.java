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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.BatchContext;
import run.ratchet.api.JobResult;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.SerializablePredicate;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.ri.testsupport.EncryptionTestKit;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.ResultPersistenceStrategy;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;

@ExtendWith(MockitoExtension.class)
class WorkflowConditionEvaluatorTest {
  public static boolean nullsBesideContext(Object literal, Object captured, JobResult<?> result) {
    return literal == null && captured == null && result != null && result.isSuccess();
  }

  public static boolean allSlotsReceiveContext(Object first, Object second, JobResult<?> result) {
    return first == result && second == result && result.isSuccess();
  }

  @Test
  void explicitIndexesPreserveLiteralAndCapturedNulls() {
    Object captured = null;
    SerializablePredicate<JobResult<?>> predicate =
        result -> nullsBesideContext(null, captured, result);
    String expression = serializeCondition(predicate);
    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
            parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void absentIndexesRetainFillEveryNullBehavior() {
    JobPayload payload =
        new JobPayload(
            WorkflowConditionEvaluatorTest.class.getName(),
            "allSlotsReceiveContext",
            "(Ljava/lang/Object;Ljava/lang/Object;Lrun/ratchet/api/JobResult;)Z",
            true,
            Arrays.asList(null, null, null),
            null);
    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(
                WorkflowCondition.ConditionType.CUSTOM, payloadSerializer.serialize(payload)),
            parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void conditionRejectsUnavailableParameterIndex() {
    JobPayload payload =
        new JobPayload(
            WorkflowConditionEvaluatorTest.class.getName(),
            "allSlotsReceiveContext",
            "(Ljava/lang/Object;Ljava/lang/Object;Lrun/ratchet/api/JobResult;)Z",
            true,
            Arrays.asList(null, null, null),
            Arrays.asList(null, null, 1));
    assertThrows(
        IllegalStateException.class,
        () ->
            evaluator.evaluate(
                conditionWithExpression(
                    WorkflowCondition.ConditionType.CUSTOM, payloadSerializer.serialize(payload)),
                parentJob(JobStatus.SUCCEEDED)));
  }

  /** Static predicate methods used as method references in tests — avoids CDI bean lookup. */
  public static final class TestConditions {
    public static boolean batchHasOneFailure(BatchContext ctx) {
      return ctx.failedItems() == 1;
    }

    public static boolean matchesText(String value) {
      return "rcph:e:_w==".equals(value);
    }

    public static boolean matchesResult(JobResult<String> result) {
      return matchesText(result.getValue());
    }

    public static boolean isHighValue(Object value) {
      return ((Number) value).intValue() > 100;
    }

    public static boolean jobSucceeded(JobResult<?> result) {
      return result.isSuccess();
    }

    public static boolean isUnapproved(BranchDecision result) {
      return !result.approved;
    }

    public static boolean customSawUnapproved(JobResult<BranchDecision> result) {
      return result.getValue() != null && !result.getValue().approved;
    }

    public static boolean hasUserTruncationFlag(BranchDecision result) {
      return result._truncated && result.approved;
    }

    public static boolean throwsDuringEvaluation(JobResult<?> result) {
      throw new IllegalStateException("predicate failed");
    }
  }

  public static final class BeanCondition {
    public boolean hasExpectedFailureCount(BatchContext ctx) {
      return ctx.failedItems() == 2;
    }
  }

  public static final class BranchDecision {
    private static final AtomicInteger DEFAULT_CONSTRUCTIONS = new AtomicInteger();

    public boolean _truncated;
    public boolean approved;
    public String explanation;

    public BranchDecision() {
      DEFAULT_CONSTRUCTIONS.incrementAndGet();
    }

    BranchDecision(boolean truncated, boolean approved, String explanation) {
      this._truncated = truncated;
      this.approved = approved;
      this.explanation = explanation;
    }
  }

  private final ClassPolicy classPolicy = className -> true;
  private final PayloadSerializer payloadSerializer = new JsonbTestPayloadSerializer();
  @Mock private BatchStore batchStore;
  @Mock private BeanResolver beanResolver;
  private WorkflowConditionEvaluator evaluator;

  private static JobEntity parentJob(JobStatus status) {
    JobEntity job = new JobEntity();
    job.setId(new UUID(0L, 1L));
    job.setStatus(status);
    job.setJobType(JobExecutionType.SINGLE);
    return job;
  }

  private static JobEntity batchParent(JobStatus status) {
    JobEntity job = new JobEntity();
    job.setId(new UUID(0L, 10L));
    job.setStatus(status);
    job.setJobType(JobExecutionType.BATCH_PARENT);
    return job;
  }

  private static WorkflowConditionEntity condition(WorkflowCondition.ConditionType type) {
    WorkflowConditionEntity c = new WorkflowConditionEntity();
    c.setId(new UUID(0L, 100L));
    c.setConditionType(type);
    return c;
  }

  private static WorkflowConditionEntity conditionWithExpression(
      WorkflowCondition.ConditionType type, String expression) {
    WorkflowConditionEntity c = condition(type);
    c.setConditionExpression(expression);
    return c;
  }

  private static BatchEntity batch(int total, int completed, int failed) {
    BatchEntity b = new BatchEntity();
    b.setId(new UUID(0L, 10L));
    b.setTotalItems(total);
    b.setCompletedItems(completed);
    b.setFailedItems(failed);
    return b;
  }

  private String serializeCondition(Serializable predicate) {
    return payloadSerializer.serialize(JobPayloadFactory.fromConditionLambda(predicate));
  }

  private WorkflowConditionEvaluator evaluatorAllowingBranchDecision() {
    ClassPolicy allowBranchDecision =
        new ClassPolicy() {
          @Override
          public boolean isAllowed(String className) {
            return true;
          }

          @Override
          public boolean isAllowedForResultType(String className) {
            return BranchDecision.class.getName().equals(className);
          }
        };
    return new WorkflowConditionEvaluator(
        batchStore, beanResolver, allowBranchDecision, payloadSerializer);
  }

  private SerializedJobResult persistOversizedBranchDecision(JobEntity parent) {
    DefaultResultPersistenceStrategy strategy =
        new DefaultResultPersistenceStrategy(
            RatchetOptions.builder().payload(payload -> payload.maxResultBytes(8)).build(),
            payloadSerializer,
            null);
    return strategy.serialize(
        parent.getId(),
        new BranchDecision(false, true, "This explanation is intentionally oversized"));
  }

  @BeforeEach
  void setUp() {
    evaluator =
        new WorkflowConditionEvaluator(batchStore, beanResolver, classPolicy, payloadSerializer);
  }

  @AfterEach
  void resetEncryption() {
    EncryptionHolder.disable();
  }

  @Test
  void success_succeededParent_returnsTrue() {
    assertTrue(
        evaluator.evaluate(
            condition(WorkflowCondition.ConditionType.SUCCESS), parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void success_failedParent_returnsFalse() {
    assertFalse(
        evaluator.evaluate(
            condition(WorkflowCondition.ConditionType.SUCCESS), parentJob(JobStatus.FAILED)));
  }

  @Test
  void failure_failedParent_returnsTrue() {
    assertTrue(
        evaluator.evaluate(
            condition(WorkflowCondition.ConditionType.FAILURE), parentJob(JobStatus.FAILED)));
  }

  @Test
  void failure_succeededParent_returnsFalse() {
    assertFalse(
        evaluator.evaluate(
            condition(WorkflowCondition.ConditionType.FAILURE), parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void foldFailureSelectsOnlyBatchFailure() {
    JobEntity parent = batchParent(JobStatus.FAILED);
    BatchEntity batch = batch(10, 10, 0);
    batch.setReducer("{}");
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch));
    assertFalse(
        evaluator.evaluate(condition(WorkflowCondition.ConditionType.BATCH_SUCCESS), parent));
    assertTrue(
        evaluator.evaluate(condition(WorkflowCondition.ConditionType.BATCH_FAILURE), parent));
    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_SUCCESS_RATE, "0"),
            parent));
    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_FAILURE_COUNT, "99"),
            parent));
    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(
                WorkflowCondition.ConditionType.BATCH_CUSTOM, "never evaluated"),
            parent));
  }

  @Test
  void batchSuccess_allComplete_returnsTrue() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(10, 10, 0)));

    assertTrue(
        evaluator.evaluate(condition(WorkflowCondition.ConditionType.BATCH_SUCCESS), parent));
  }

  @Test
  void batchSuccess_withFailures_returnsFalse() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(10, 8, 2)));

    assertFalse(
        evaluator.evaluate(condition(WorkflowCondition.ConditionType.BATCH_SUCCESS), parent));
  }

  @Test
  void batchSuccess_notBatchParent_returnsFalse() {
    assertFalse(
        evaluator.evaluate(
            condition(WorkflowCondition.ConditionType.BATCH_SUCCESS),
            parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void batchFailure_withFailures_returnsTrue() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(10, 7, 3)));

    assertTrue(
        evaluator.evaluate(condition(WorkflowCondition.ConditionType.BATCH_FAILURE), parent));
  }

  @Test
  void batchFailure_noFailures_returnsFalse() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(10, 10, 0)));

    assertFalse(
        evaluator.evaluate(condition(WorkflowCondition.ConditionType.BATCH_FAILURE), parent));
  }

  @Test
  void batchSuccessRate_aboveThreshold_returnsTrue() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(100, 96, 4)));

    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_SUCCESS_RATE, "0.90"),
            parent));
  }

  @Test
  void batchSuccessRate_belowThreshold_returnsFalse() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(100, 80, 20)));

    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_SUCCESS_RATE, "0.95"),
            parent));
  }

  @Test
  void batchSuccessRate_invalidThreshold_returnsFalse() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(100, 80, 20)));

    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(
                WorkflowCondition.ConditionType.BATCH_SUCCESS_RATE, "not-a-number"),
            parent));
  }

  @Test
  void batchFailureCount_withinLimit_returnsTrue() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(100, 97, 3)));

    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_FAILURE_COUNT, "5"),
            parent));
  }

  @Test
  void batchFailureCount_exceedingLimit_returnsFalse() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(100, 90, 10)));

    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_FAILURE_COUNT, "5"),
            parent));
  }

  @Test
  void batchFailureCount_invalidThreshold_returnsFalse() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(100, 90, 10)));

    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(
                WorkflowCondition.ConditionType.BATCH_FAILURE_COUNT, "not-a-number"),
            parent));
  }

  @Test
  void customCondition_methodRefOnContext_evaluates() {
    // JobResult::isSuccess — instance method called on the JobResult context arg; no CDI bean
    // needed
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    String expression =
        serializeCondition((SerializablePredicate<JobResult<?>>) JobResult::isSuccess);

    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression), parent));
  }

  @Test
  void customCondition_decryptsEncryptedPredicatePayload() {
    EncryptionTestKit.install(true);
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    String expression =
        PayloadEncryptor.encryptArgs(
            serializeCondition((SerializablePredicate<JobResult<?>>) JobResult::isSuccess),
            true,
            EncryptionTarget.predicate(parent.getId()));

    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression), parent));
  }

  @Test
  void customCondition_transientKeyOutage_propagatesRetryable() {
    EncryptionTestKit.install(true);
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    String expression =
        PayloadEncryptor.encryptArgs(
            serializeCondition((SerializablePredicate<JobResult<?>>) JobResult::isSuccess),
            true,
            EncryptionTarget.predicate(parent.getId()));
    // The key provider goes transiently unreachable before the predicate is read back.
    EncryptionHolder.install(
        List.of(new EncryptionTestKit.AesGcmEngine()),
        EncryptionTestKit.ALGORITHM_ID,
        new TransientKeyProvider(),
        true);

    assertThrows(
        KeyProviderUnavailableException.class,
        () ->
            evaluator.findMissingTarget(
                conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
                parent.getId()));
    // Transient -> retryable: propagates as KeyProviderUnavailableException, not a config error.
    assertThrows(
        KeyProviderUnavailableException.class,
        () ->
            evaluator.evaluate(
                conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
                parent));
  }

  @Test
  void batchCondition_transientStoreFailure_propagatesInsteadOfReadingAsFalse() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId()))
        .thenThrow(new RatchetTransientStoreException("read failed"));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> evaluator.evaluate(condition(WorkflowCondition.ConditionType.BATCH_SUCCESS), parent));
  }

  @ParameterizedTest
  @ValueSource(strings = {"BATCH_SUCCESS", "BATCH_FAILURE", "BATCH_CUSTOM"})
  void batchCondition_unreadableBatch_defersInsteadOfReadingAsFalse(String type) {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    IllegalStateException outage = new IllegalStateException("connection closed");
    when(batchStore.findBatchById(parent.getId())).thenThrow(outage);

    RatchetTransientStoreException deferred =
        assertThrows(
            RatchetTransientStoreException.class,
            () ->
                evaluator.evaluate(
                    condition(WorkflowCondition.ConditionType.valueOf(type)), parent));
    assertSame(outage, deferred.getCause());
  }

  @Test
  void customCondition_forgottenKeyPoison_failsHardAsConfigurationError() {
    EncryptionTestKit.install(true);
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    String expression =
        PayloadEncryptor.encryptArgs(
            serializeCondition((SerializablePredicate<JobResult<?>>) JobResult::isSuccess),
            true,
            EncryptionTarget.predicate(parent.getId()));
    // The key the predicate was written under is permanently gone.
    EncryptionHolder.install(
        List.of(new EncryptionTestKit.AesGcmEngine()),
        EncryptionTestKit.ALGORITHM_ID,
        new ForgottenKeyProvider(),
        true);

    assertTrue(
        evaluator
            .findMissingTarget(
                conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
                parent.getId())
            .isEmpty());
    // Poison -> permanent configuration failure (a WorkflowConditionConfigurationException, which
    // is
    // an IllegalStateException), distinct from the transient KeyProviderUnavailableException above.
    assertThrows(
        IllegalStateException.class,
        () ->
            evaluator.evaluate(
                conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
                parent));
  }

  private static final class TransientKeyProvider implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      throw new KeyProviderUnavailableException("KMS unreachable");
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new KeyProviderUnavailableException("KMS unreachable");
    }
  }

  private static final class ForgottenKeyProvider implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      throw new KeyNotFoundException("key forgotten");
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new KeyNotFoundException("No key for id: " + keyId);
    }
  }

  @Test
  void customCondition_nullExpression_returnsFalse() {
    assertFalse(
        evaluator.evaluate(
            condition(WorkflowCondition.ConditionType.CUSTOM), parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void customCondition_unknownTargetClass_failsHard() {
    String expression =
        payloadSerializer.serialize(
            new JobPayload("com.example.DoesNotExist", "test", "()Z", true, List.of(), null));

    assertThrows(
        IllegalStateException.class,
        () ->
            evaluator.evaluate(
                conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
                parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void customCondition_unknownMethod_failsHard() {
    String expression =
        payloadSerializer.serialize(
            new JobPayload(
                TestConditions.class.getName(), "doesNotExist", "()Z", true, List.of(), null));

    assertThrows(
        IllegalStateException.class,
        () ->
            evaluator.evaluate(
                conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
                parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void customCondition_classPolicyDeniedTarget_returnsFalse() {
    ClassPolicy denyConditionTarget =
        className -> !TestConditions.class.getName().equals(className);
    WorkflowConditionEvaluator restrictedEvaluator =
        new WorkflowConditionEvaluator(
            batchStore, beanResolver, denyConditionTarget, payloadSerializer);
    String expression =
        payloadSerializer.serialize(
            new JobPayload(
                TestConditions.class.getName(),
                "jobSucceeded",
                "(Lrun/ratchet/api/JobResult;)Z",
                true,
                List.of(),
                null));

    assertFalse(
        restrictedEvaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
            parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void customCondition_predicateThrows_returnsFalse() {
    String expression =
        payloadSerializer.serialize(
            new JobPayload(
                TestConditions.class.getName(),
                "throwsDuringEvaluation",
                "(Lrun/ratchet/api/JobResult;)Z",
                true,
                List.of(),
                null));

    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
            parentJob(JobStatus.SUCCEEDED)));
  }

  @Test
  void resultAndCustomConditionsSeePlainTextWithCiphertextPrefix() {
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    parent.setJobResult(
        PayloadEncryptor.encryptJsonColumn(
            "\"rcph:e:_w==\"",
            false,
            EncryptionTarget.rowBound(ProtectedSurface.RESULT, parent.getId())));
    parent.setResultType(String.class.getName());
    String value = serializeCondition((SerializablePredicate<String>) TestConditions::matchesText);
    String custom =
        serializeCondition(
            (SerializablePredicate<JobResult<String>>) TestConditions::matchesResult);
    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.RESULT_VALUE, value), parent));
    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, custom), parent));
  }

  @Test
  void resultValue_staticMethodRef_evaluates() {
    // TestConditions::isHighValue — static method reference; no CDI bean needed
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    parent.setJobResult("150");
    parent.setResultType("java.lang.Integer");
    String expression =
        serializeCondition((SerializablePredicate<Object>) TestConditions::isHighValue);

    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.RESULT_VALUE, expression),
            parent));
  }

  @Test
  void resultValue_truncatedAllowedCustomResultFailsClosedBeforeTypedDeserialization() {
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    SerializedJobResult persisted = persistOversizedBranchDecision(parent);
    parent.setJobResult(persisted.json());
    parent.setResultType(persisted.type());
    String expression =
        serializeCondition((SerializablePredicate<BranchDecision>) TestConditions::isUnapproved);
    BranchDecision.DEFAULT_CONSTRUCTIONS.set(0);

    IllegalStateException failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                evaluatorAllowingBranchDecision()
                    .evaluate(
                        conditionWithExpression(
                            WorkflowCondition.ConditionType.RESULT_VALUE, expression),
                        parent));

    assertTrue(failure.getMessage().contains("truncated"));
    assertTrue(failure.getMessage().contains(parent.getId().toString()));
    assertEquals(0, BranchDecision.DEFAULT_CONSTRUCTIONS.get());
  }

  @Test
  void custom_truncatedAllowedCustomResultFailsClosedBeforeTypedDeserialization() {
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    SerializedJobResult persisted = persistOversizedBranchDecision(parent);
    parent.setJobResult(persisted.json());
    parent.setResultType(persisted.type());
    String expression =
        serializeCondition(
            (SerializablePredicate<JobResult<BranchDecision>>) TestConditions::customSawUnapproved);
    BranchDecision.DEFAULT_CONSTRUCTIONS.set(0);

    IllegalStateException failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                evaluatorAllowingBranchDecision()
                    .evaluate(
                        conditionWithExpression(WorkflowCondition.ConditionType.CUSTOM, expression),
                        parent));

    assertTrue(failure.getMessage().contains("truncated"));
    assertTrue(failure.getMessage().contains(parent.getId().toString()));
    assertEquals(0, BranchDecision.DEFAULT_CONSTRUCTIONS.get());
  }

  @Test
  void resultValue_encryptedTruncationFailsClosedWithoutDecryptingMarker() {
    EncryptionTestKit.install(true);
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    SerializedJobResult persisted = persistOversizedBranchDecision(parent);
    parent.setJobResult(persisted.json());
    parent.setResultType(persisted.type());
    String expression =
        serializeCondition((SerializablePredicate<BranchDecision>) TestConditions::isUnapproved);
    EncryptionHolder.install(
        List.of(new EncryptionTestKit.AesGcmEngine()),
        EncryptionTestKit.ALGORITHM_ID,
        new TransientKeyProvider(),
        true);
    BranchDecision.DEFAULT_CONSTRUCTIONS.set(0);

    IllegalStateException failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                evaluatorAllowingBranchDecision()
                    .evaluate(
                        conditionWithExpression(
                            WorkflowCondition.ConditionType.RESULT_VALUE, expression),
                        parent));

    assertTrue(failure.getMessage().contains("truncated"));
    assertEquals(0, BranchDecision.DEFAULT_CONSTRUCTIONS.get());
  }

  @Test
  void resultValue_userJsonWithTruncationFlagDoesNotCollideWithReservedState() {
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    BranchDecision userResult = new BranchDecision(true, true, "user-owned marker-like field");
    ResultPersistenceStrategy customStrategy =
        (jobId, result) ->
            new SerializedJobResult(
                payloadSerializer.serialize(result), BranchDecision.class.getName());
    SerializedJobResult persisted = customStrategy.serialize(parent.getId(), userResult);
    parent.setJobResult(persisted.json());
    parent.setResultType(persisted.type());
    String expression =
        serializeCondition(
            (SerializablePredicate<BranchDecision>) TestConditions::hasUserTruncationFlag);

    assertTrue(
        evaluatorAllowingBranchDecision()
            .evaluate(
                conditionWithExpression(WorkflowCondition.ConditionType.RESULT_VALUE, expression),
                parent));
  }

  /**
   * Result type that is invocation-allowed but must NOT be instantiated from {@code result_type}.
   */
  public static final class ForbiddenResult {
    public String value;

    public boolean matches() {
      return true;
    }
  }

  @Test
  void resultValue_deniedGenericTypeFallsBackToNativeList() {
    ClassPolicy policy = className -> !className.equals("com.example.Denied");
    WorkflowConditionEvaluator restrictedEvaluator =
        new WorkflowConditionEvaluator(batchStore, beanResolver, policy, payloadSerializer);
    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    parent.setJobResult("[1,2]");
    parent.setResultType("java.util.List<com.example.Denied>");
    String expression =
        serializeCondition(
            (SerializablePredicate<Object>) WorkflowConditionEvaluatorTest::isNativeNumberList);

    assertTrue(
        restrictedEvaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.RESULT_VALUE, expression),
            parent));
  }

  public static boolean isNativeNumberList(Object value) {
    return value instanceof List<?> values
        && values.size() == 2
        && values.get(0) instanceof Number first
        && first.intValue() == 1
        && values.get(1) instanceof Number second
        && second.intValue() == 2;
  }

  @Test
  void resultValue_invocationAllowedButNotResultRegistered_isNotInstantiated() {
    // The class is on the invocation allowlist (isAllowed -> true) but NOT on the narrower
    // result-type allowlist (isAllowedForResultType -> false). The stored result_type must not be
    // instantiated; the engine falls back to JSON-native parsing instead.
    ClassPolicy invocationOnly =
        new ClassPolicy() {
          @Override
          public boolean isAllowed(String className) {
            return true;
          }
          // isAllowedForResultType defaults to false (deny).
        };
    WorkflowConditionEvaluator restrictedEvaluator =
        new WorkflowConditionEvaluator(batchStore, beanResolver, invocationOnly, payloadSerializer);

    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    parent.setJobResult("{\"value\":\"x\"}");
    parent.setResultType(ForbiddenResult.class.getName());
    // Predicate asserts the value it receives is NOT a ForbiddenResult instance — it is the
    // JSON-native map produced by the fallback.
    String expression =
        serializeCondition(
            (SerializablePredicate<Object>) WorkflowConditionEvaluatorTest::notForbidden);

    assertTrue(
        restrictedEvaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.RESULT_VALUE, expression),
            parent));
  }

  public static boolean notForbidden(Object value) {
    return !(value instanceof ForbiddenResult);
  }

  @Test
  void resultValue_resultTypeRegistered_isInstantiated() {
    // When the result type is opted in to the narrower result-type allowlist, it IS instantiated.
    ClassPolicy allowResultType =
        new ClassPolicy() {
          @Override
          public boolean isAllowed(String className) {
            return true;
          }

          @Override
          public boolean isAllowedForResultType(String className) {
            return ForbiddenResult.class.getName().equals(className);
          }
        };
    WorkflowConditionEvaluator restrictedEvaluator =
        new WorkflowConditionEvaluator(
            batchStore, beanResolver, allowResultType, payloadSerializer);

    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    parent.setJobResult("{\"value\":\"x\"}");
    parent.setResultType(ForbiddenResult.class.getName());
    String expression =
        serializeCondition(
            (SerializablePredicate<Object>) WorkflowConditionEvaluatorTest::isForbidden);

    assertTrue(
        restrictedEvaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.RESULT_VALUE, expression),
            parent));
  }

  public static boolean isForbidden(Object value) {
    return value instanceof ForbiddenResult;
  }

  @Test
  void resultValue_classPolicyDenied_returnsFalse() {
    ClassPolicy denyAll = className -> false;
    WorkflowConditionEvaluator restrictedEvaluator =
        new WorkflowConditionEvaluator(batchStore, beanResolver, denyAll, payloadSerializer);

    JobEntity parent = parentJob(JobStatus.SUCCEEDED);
    parent.setJobResult("150");
    parent.setResultType("java.lang.Integer");

    // ClassPolicy blocks result-type deserialization before the expression is evaluated
    assertFalse(
        restrictedEvaluator.evaluate(
            condition(WorkflowCondition.ConditionType.RESULT_VALUE), parent));
  }

  @Test
  void batchCustom_staticMethodRef_evaluates() {
    // TestConditions::batchHasOneFailure — static method reference; no CDI bean needed
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(10, 9, 1)));
    String expression =
        serializeCondition(
            (SerializablePredicate<BatchContext>) TestConditions::batchHasOneFailure);

    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_CUSTOM, expression),
            parent));
  }

  @Test
  void batchCustom_staticMethodRefFalse_returnsFalse() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(10, 10, 0)));
    String expression =
        serializeCondition(
            (SerializablePredicate<BatchContext>) TestConditions::batchHasOneFailure);

    assertFalse(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_CUSTOM, expression),
            parent));
  }

  @Test
  void batchCustom_cdiBeanReceiver_evaluates() {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(10, 8, 2)));
    BeanCondition bean = new BeanCondition();
    when(beanResolver.acquire(BeanCondition.class)).thenCallRealMethod();
    when(beanResolver.resolve(BeanCondition.class)).thenReturn(bean);
    String expression =
        payloadSerializer.serialize(
            new JobPayload(
                BeanCondition.class.getName(),
                "hasExpectedFailureCount",
                "(Lrun/ratchet/api/BatchContext;)Z",
                false,
                Collections.singletonList(null),
                null));

    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_CUSTOM, expression),
            parent));
  }

  @ParameterizedTest
  @ValueSource(strings = {"0.0", "0.90", "1.0"})
  void batchSuccessRate_zeroTotalItems_returnsTrue(String threshold) {
    JobEntity parent = batchParent(JobStatus.SUCCEEDED);
    when(batchStore.findBatchById(parent.getId())).thenReturn(Optional.of(batch(0, 0, 0)));

    assertTrue(
        evaluator.evaluate(
            conditionWithExpression(WorkflowCondition.ConditionType.BATCH_SUCCESS_RATE, threshold),
            parent));
  }
}
