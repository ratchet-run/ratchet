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

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.jboss.logging.Logger;
import run.ratchet.api.BatchContext;
import run.ratchet.api.JobResult;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.core.internal.ManagedInvocation;
import run.ratchet.ri.payload.ArgumentCoercion;
import run.ratchet.ri.payload.ArgumentMaterializer;
import run.ratchet.ri.payload.RuntimeArguments;
import run.ratchet.ri.security.JobSecurityValidator;
import run.ratchet.ri.security.MethodLookup;
import run.ratchet.ri.security.TargetLookup;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.SerializedJobResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;

/**
 * Evaluates workflow conditions against parent job results to decide which child jobs to schedule.
 */
@ApplicationScoped
public class WorkflowConditionEvaluator {

  private static final Logger log = Logger.getLogger(WorkflowConditionEvaluator.class);

  private final BatchStore batchStore;
  private final BeanResolver beanResolver;
  private final ClassPolicy classPolicy;
  private final PayloadSerializer payloadSerializer;

  protected WorkflowConditionEvaluator() {
    this.batchStore = null;
    this.beanResolver = null;
    this.classPolicy = null;
    this.payloadSerializer = null;
  }

  @Inject
  public WorkflowConditionEvaluator(
      Instance<BatchStore> batchStore,
      BeanResolver beanResolver,
      ClassPolicy classPolicy,
      PayloadSerializer payloadSerializer) {
    this(
        batchStore.isResolvable() ? batchStore.get() : null,
        beanResolver,
        classPolicy,
        payloadSerializer);
  }

  /** Constructor for tests that supply a store directly (or {@code null} for no batch support). */
  public WorkflowConditionEvaluator(
      BatchStore batchStore,
      BeanResolver beanResolver,
      ClassPolicy classPolicy,
      PayloadSerializer payloadSerializer) {
    this.batchStore = batchStore;
    this.beanResolver = beanResolver;
    this.classPolicy = classPolicy;
    this.payloadSerializer = payloadSerializer;
  }

  public boolean evaluate(WorkflowConditionEntity condition, JobEntity parentJob) {
    try {
      return switch (condition.getConditionType()) {
        case SUCCESS -> evaluateSuccess(parentJob);
        case FAILURE -> evaluateFailure(parentJob);
        case CUSTOM -> evaluateCustomCondition(condition, parentJob);
        case RESULT_VALUE -> evaluateResultCondition(condition, parentJob);
        case BATCH_SUCCESS -> evaluateBatchSuccess(parentJob);
        case BATCH_FAILURE -> evaluateBatchFailure(parentJob);
        case BATCH_SUCCESS_RATE -> evaluateBatchSuccessRate(condition, parentJob);
        case BATCH_FAILURE_COUNT -> evaluateBatchFailureCount(condition, parentJob);
        case BATCH_CUSTOM -> evaluateBatchCustom(condition, parentJob);
      };
    } catch (WorkflowConditionConfigurationException | ConditionCodeUnavailableException e) {
      throw e;
    } catch (KeyProviderUnavailableException
        | UnsupportedEnvelopeVersionException
        | RatchetTransientStoreException e) {
      // Deferrable: a key-provider or store outage, or a predicate written by a newer Ratchet that
      // this node cannot read yet. Each could succeed later, once the outage ends or this node is
      // upgraded. Propagate it so the scheduler keeps the branches and defers the decision.
      throw e;
    } catch (Exception e) {
      log.errorf(
          e,
          "Condition evaluation error for %s on job %s: %s",
          condition.getId(),
          parentJob.getId(),
          e.getMessage());
      return false;
    }
  }

  private Optional<BatchEntity> getBatchForParent(JobEntity parentJob) {
    if (batchStore == null || parentJob.getJobType() != JobExecutionType.BATCH_PARENT) {
      return Optional.empty();
    }
    try {
      return batchStore.findBatchById(parentJob.getId());
    } catch (RatchetTransientStoreException e) {
      throw e;
    } catch (RuntimeException e) {
      // A batch that cannot be read says nothing about how the batch ended. Defer, as the
      // scheduler does for unreadable conditions, so a store outage cannot cancel a branch.
      throw new RatchetTransientStoreException("Cannot read batch " + parentJob.getId(), e);
    }
  }

  private JobResult<?> createJobResult(JobEntity job) {
    return JobResult.of(
        job.getStatus() == JobStatus.SUCCEEDED,
        parseJobResult(job.getJobResult(), job.getResultType(), job.getId()),
        job.getLastError(),
        null,
        job.getExecutionDurationMs(),
        job.getExecutionStartTime(),
        job.getExecutionEndTime(),
        createMetadata(job));
  }

  private Map<String, Object> createMetadata(JobEntity job) {
    Map<String, Object> metadata = new HashMap<>();
    putMetadata(metadata, "jobId", job.getId());
    putMetadata(metadata, "jobType", job.getPublicJobType().name());
    putMetadata(metadata, "businessKey", job.getBusinessKey());
    metadata.put("attempts", job.getAttempts());
    return metadata;
  }

  private static void putMetadata(Map<String, Object> metadata, String key, Object value) {
    if (value != null) {
      metadata.put(key, value);
    }
  }

  private boolean evaluateBatchCustom(WorkflowConditionEntity condition, JobEntity parentJob) {
    return getBatchForParent(parentJob)
        .map(
            batch -> {
              if (parentJob.getStatus() == JobStatus.FAILED && batch.getFailedItems() == 0)
                return false;
              BatchContext context =
                  new BatchContext(
                      batch.getId(),
                      batch.getTotalItems(),
                      batch.getCompletedItems(),
                      batch.getFailedItems());
              return invokePredicatePayload(
                  condition.getConditionExpression(), context, parentJob.getId());
            })
        .orElse(false);
  }

  private boolean evaluateBatchFailure(JobEntity parentJob) {
    return getBatchForParent(parentJob)
        .map(batch -> batch.getFailedItems() > 0 || parentJob.getStatus() == JobStatus.FAILED)
        .orElse(false);
  }

  private boolean evaluateBatchFailureCount(
      WorkflowConditionEntity condition, JobEntity parentJob) {
    return getBatchForParent(parentJob)
        .map(
            batch -> {
              if (parentJob.getStatus() == JobStatus.FAILED && batch.getFailedItems() == 0)
                return false;
              try {
                int maxFailures = Integer.parseInt(condition.getConditionExpression());
                return batch.getFailedItems() <= maxFailures;
              } catch (NumberFormatException e) {
                log.errorf(
                    "Invalid failure count threshold: %s", condition.getConditionExpression());
                return false;
              }
            })
        .orElse(false);
  }

  private boolean evaluateBatchSuccess(JobEntity parentJob) {
    return getBatchForParent(parentJob)
        .map(
            batch ->
                parentJob.getStatus() == JobStatus.SUCCEEDED
                    && batch.getFailedItems() == 0
                    && batch.getCompletedItems() == batch.getTotalItems())
        .orElse(false);
  }

  private boolean evaluateBatchSuccessRate(WorkflowConditionEntity condition, JobEntity parentJob) {
    return getBatchForParent(parentJob)
        .map(
            batch -> {
              if (parentJob.getStatus() == JobStatus.FAILED && batch.getFailedItems() == 0)
                return false;
              double actualSuccessRate =
                  batch.getTotalItems() == 0
                      ? 1.0
                      : batch.getCompletedItems() / (double) batch.getTotalItems();
              try {
                double requiredRate = Double.parseDouble(condition.getConditionExpression());
                return actualSuccessRate >= requiredRate;
              } catch (NumberFormatException e) {
                log.errorf(
                    "Invalid success rate threshold: %s", condition.getConditionExpression());
                return false;
              }
            })
        .orElse(false);
  }

  private boolean evaluateCustomCondition(WorkflowConditionEntity condition, JobEntity parentJob) {
    return invokePredicatePayload(
        condition.getConditionExpression(), createJobResult(parentJob), parentJob.getId());
  }

  private boolean evaluateFailure(JobEntity parentJob) {
    return parentJob.getStatus() == JobStatus.FAILED;
  }

  private boolean evaluateResultCondition(WorkflowConditionEntity condition, JobEntity parentJob) {
    if (parentJob.getJobResult() == null) {
      return false;
    }
    Object jobResult =
        parseJobResult(parentJob.getJobResult(), parentJob.getResultType(), parentJob.getId());
    if (jobResult == null) {
      return false;
    }
    return invokePredicatePayload(condition.getConditionExpression(), jobResult, parentJob.getId());
  }

  private boolean evaluateSuccess(JobEntity parentJob) {
    return parentJob.getStatus() == JobStatus.SUCCEEDED;
  }

  /**
   * Returns the class or method that the condition's predicate names and this node does not have.
   * Empty for a predicate that is refused, broken or can never be read, because {@link #evaluate}
   * decides those. A key service outage or a newer envelope version is thrown.
   */
  public Optional<TargetLookup> findMissingTarget(
      WorkflowConditionEntity condition, UUID parentJobId) {
    String expression = condition.getConditionExpression();
    if (expression == null || condition.getConditionType() == null) return Optional.empty();
    switch (condition.getConditionType()) {
      case CUSTOM, RESULT_VALUE, BATCH_CUSTOM -> {
        try {
          JobPayload payload = readPredicate(expression, parentJobId);
          if (payload != null) {
            TargetLookup lookup = lookUp(payload);
            if (lookup.missing()) return Optional.of(lookup);
          }
        } catch (KeyProviderUnavailableException
            | UnsupportedEnvelopeVersionException
            | RatchetTransientStoreException e) {
          throw e;
        } catch (RuntimeException unreadable) {
          return Optional.empty();
        }
      }
      default -> {}
    }
    return Optional.empty();
  }

  private JobPayload readPredicate(String expression, UUID parentJobId) {
    return payloadSerializer.deserialize(
        PayloadEncryptor.decryptArgs(expression, EncryptionTarget.predicate(parentJobId)),
        JobPayload.class);
  }

  private TargetLookup lookUp(JobPayload payload) {
    return new JobSecurityValidator(classPolicy == null ? name -> true : classPolicy)
        .lookUp(payload);
  }

  /**
   * Deserializes a {@link JobPayload} from {@code expression} and reflectively invokes the
   * described method, passing {@code contextArg} as the runtime argument. Four invocation shapes
   * are supported:
   *
   * <ul>
   *   <li><b>Static method reference</b> ({@code args} empty, {@code parameterTypes} non-empty) —
   *       the SAM parameter maps to the method's first parameter; {@code contextArg} is passed
   *       directly.
   *   <li><b>Static inline lambda</b> ({@code args} non-empty) — null slots in stored args are
   *       filled with {@code contextArg}.
   *   <li><b>Instance method on context</b> ({@code args} empty, {@code !isStatic}) — {@code
   *       contextArg} is the receiver (e.g. {@code JobResult::isSuccess}).
   *   <li><b>Instance method via CDI bean</b> ({@code args} non-empty, {@code !isStatic}) — CDI
   *       bean is the receiver; indexed slots are filled with {@code contextArg}. Without index
   *       metadata, all null slots receive the context argument.
   * </ul>
   */
  private boolean invokePredicatePayload(String expression, Object contextArg, UUID parentJobId) {
    if (expression == null) {
      return false;
    }
    try {
      JobPayload payload = readPredicate(expression, parentJobId);
      if (payload == null) {
        return false;
      }
      verifyClassAllowed(payload.target(), "condition expression target");
      TargetLookup lookup = lookUp(payload);
      if (lookup.missing() || lookup.status() == TargetLookup.Status.BROKEN) {
        throw new ConditionCodeUnavailableException(lookup.failure(), lookup.missing());
      }
      Class<?> cls =
          Class.forName(payload.target(), false, Thread.currentThread().getContextClassLoader());
      Method method = findMethod(cls, payload);
      payload =
          ArgumentMaterializer.materialize(
              payload, method.getGenericParameterTypes(), payloadSerializer, classPolicy);
      Object target;
      Object[] args;
      if (payload.isStatic()) {
        target = null;
        if (payload.args().isEmpty()) {
          // Static method reference: SAM parameter maps to the method's first parameter
          args = payload.parameterTypes().length > 0 ? new Object[] {contextArg} : new Object[0];
        } else {
          args = fillArgs(payload, contextArg);
        }
      } else if (payload.args().isEmpty()) {
        // Instance method reference where the SAM parameter is the receiver (e.g. Result::isOk)
        target = contextArg;
        args = new Object[0];
      } else {
        try (BeanResolver.ManagedBean handle = beanResolver.acquire(cls)) {
          target = handle.instance();
          method = ManagedInvocation.exposedMethod(method, target);
          args = fillArgs(payload, contextArg);
          return invokeCondition(method, target, args);
        }
      }
      return invokeCondition(method, target, args);
    } catch (ConditionCodeUnavailableException e) {
      throw e;
    } catch (LinkageError | TypeNotPresentException e) {
      throw new ConditionCodeUnavailableException(e, false);
    } catch (InvocationTargetException e) {
      // The predicate needs a class or method that this node lacks. That is not a "no".
      if (e.getCause() instanceof LinkageError || e.getCause() instanceof TypeNotPresentException)
        throw new ConditionCodeUnavailableException(e.getCause(), false);
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      log.errorf(cause, "Condition expression evaluation failed: %s", cause.getMessage());
      return false;
    } catch (ClassNotFoundException | NoSuchMethodException | IllegalAccessException e) {
      throw new WorkflowConditionConfigurationException(
          "Invalid workflow condition expression metadata: " + e.getMessage(), e);
    } catch (IllegalArgumentException e) {
      throw new WorkflowConditionConfigurationException(
          "Workflow condition expression cannot be invoked with the stored metadata: "
              + e.getMessage(),
          e);
    } catch (SecurityException e) {
      throw e;
    } catch (KeyProviderUnavailableException | UnsupportedEnvelopeVersionException e) {
      // Deferrable: a transient key-provider outage, or a predicate written by a newer Ratchet this
      // node cannot read yet. Stay propagatable -- do not bury it as a permanent configuration
      // error; it resolves once the provider recovers or this node is upgraded.
      throw e;
    } catch (PayloadDecryptionException | KeyNotFoundException e) {
      // Poison: corrupt/tampered ciphertext or a permanently-forgotten key. The predicate can never
      // be evaluated, so it is a permanent configuration failure.
      throw new WorkflowConditionConfigurationException(
          "Workflow condition predicate could not be decrypted: " + e.getMessage(), e);
    } catch (RuntimeException e) {
      throw new WorkflowConditionConfigurationException(
          "Workflow condition expression metadata could not be loaded: " + e.getMessage(), e);
    } catch (Exception e) {
      log.errorf(e, "Condition expression evaluation failed: %s", e.getMessage());
      return false;
    }
  }

  private static Object[] fillArgs(JobPayload payload, Object contextArg) {
    if (payload.runtimeArgIndexes() != null) {
      return RuntimeArguments.bind(
              payload, Collections.singletonList(contextArg), "Workflow condition")
          .args()
          .toArray();
    }
    List<Object> stored = payload.args();
    Object[] result = new Object[stored.size()];
    for (int i = 0; i < stored.size(); i++) {
      result[i] = stored.get(i) != null ? stored.get(i) : contextArg;
    }
    return result;
  }

  private void verifyClassAllowed(String className, String usage) {
    if (classPolicy != null && !classPolicy.isAllowed(className)) {
      throw new SecurityException("Class " + className + " is not allowed for " + usage + ".");
    }
  }

  private static Method findMethod(Class<?> cls, JobPayload payload) throws NoSuchMethodException {
    Method method = MethodLookup.findMethod(cls, payload);
    if (method != null) {
      return method;
    }
    throw new NoSuchMethodException(payload.method() + " not found in " + cls.getName());
  }

  /**
   * Deserializes a persisted job result for workflow-condition evaluation.
   *
   * <p>The stored {@code result_type} class name is attacker-controllable given write access to the
   * result columns, so it is gated by {@link ClassPolicy#isAllowedForResultType(String)} — a
   * control strictly narrower than the invocation allowlist used for predicate targets. A result
   * type that is not explicitly allowed for result deserialization is NOT instantiated; the stored
   * JSON is parsed into its native representation (numbers, strings, maps, lists) instead, which is
   * still enough for value comparisons while denying class instantiation by default.
   */
  private Object parseJobResult(String jobResultJson, String resultType, UUID jobId) {
    if (jobResultJson == null) {
      return null;
    }
    if (SerializedJobResult.isTruncatedType(resultType)) {
      throw new WorkflowConditionConfigurationException(
          "Job "
              + jobId
              + " result was truncated; value-based workflow conditions cannot be evaluated");
    }
    // Decrypt at rest before deserializing; marker-driven, so plaintext passes through.
    jobResultJson =
        PayloadEncryptor.decryptJsonColumn(
            jobResultJson, EncryptionTarget.rowBound(ProtectedSurface.RESULT, jobId));
    try {
      if (resultType != null && resultType.indexOf('<') >= 0) {
        Type type;
        try {
          type = BatchResultTypes.parse(resultType, classPolicy);
        } catch (IllegalArgumentException denied) {
          return payloadSerializer.deserialize(jobResultJson, Object.class);
        }
        return payloadSerializer.deserialize(jobResultJson, type);
      }
      if (resultType != null
          && classPolicy != null
          && classPolicy.isAllowedForResultType(resultType)) {
        Class<?> clazz =
            Class.forName(resultType, false, Thread.currentThread().getContextClassLoader());
        return payloadSerializer.deserialize(jobResultJson, clazz);
      }
      return payloadSerializer.deserialize(jobResultJson, Object.class);
    } catch (Exception e) {
      log.warnf(e, "Job result JSON parse error: %s", e.getMessage());
      return jobResultJson;
    }
  }

  private static final class WorkflowConditionConfigurationException extends IllegalStateException {
    private WorkflowConditionConfigurationException(String message) {
      super(message);
    }

    private WorkflowConditionConfigurationException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  private static boolean invokeCondition(Method method, Object target, Object[] args)
      throws InvocationTargetException, IllegalAccessException {
    return Boolean.TRUE.equals(
        method.invoke(target, ArgumentCoercion.coerce(method.getParameterTypes(), args)));
  }
}
