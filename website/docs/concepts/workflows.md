---
sidebar_position: 9
title: Workflows
description: Job chaining, conditional branching, and WorkflowCondition types
---

# Workflows

Ratchet workflows let you define multi-step job pipelines with conditional branching. Simple chains execute steps sequentially. Workflows add conditional logic -- different paths execute based on the outcome of a previous job.

Single-job workflow branches inherit the root's priority, retries, backoff and timeout, like chain steps. The resource name, tags and business key stay on the root. Batch callbacks use `withCallbackOptions` and default to no retries. Child retry, backoff and timeout settings do not apply to batch callbacks.

A job with steps or branches shows its requested scheduled time once Ratchet has saved all its children and their conditions. On MongoDB, the parent can be visible with a far-future time during submission.

If the submitting node crashes before release, orphan recovery cancels the incomplete job and its children after the longer of ten minutes and the configured orphan grace period. This requires a store that supports job queries, as all bundled stores do.

## Chains: sequential execution

The simplest workflow is a chain. Steps execute one after another, each waiting for the previous step to complete:

```java
scheduler.enqueue(() -> validateOrder(orderId))
    .then(() -> chargePayment(orderId))
    .then(() -> fulfillOrder(orderId))
    .then(() -> sendConfirmation(orderId))
    .submit();
```

### How chains work

When you call `.then()`, the engine creates multiple jobs linked by `depends_on`:

<div class="docs-diagram" role="img" aria-label="Chain dependency flow: all steps are persisted immediately, but downstream steps stay hidden until the prior step succeeds.">
  <div class="docs-diagram-flow">
    <div class="docs-diagram-card docs-diagram-card--primary">
      <strong>`validateOrder`</strong>
      <small>`scheduled_time = now`; visible to the Poller first.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--muted">
      <strong>`chargePayment`</strong>
      <small>`depends_on = validateOrder`; hidden with the sentinel scheduled time.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--muted">
      <strong>`fulfillOrder`</strong>
      <small>`depends_on = chargePayment`; released only after payment succeeds.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--muted">
      <strong>`sendConfirmation`</strong>
      <small>Final dependent step in the chain.</small>
    </div>
  </div>
</div>

All chain steps are persisted at submission time. Steps 2-N use a sentinel `scheduled_time` of `9999-12-31T23:59:59Z`, making them invisible to the Poller. When step 1 succeeds, the `ChainScheduler` sets step 2's `scheduled_time = now`, releasing it for polling. This pattern continues until the chain completes.

### Chain failure

If any step fails permanently (exhausts retries or hits `@DoNotRetry`), all downstream steps are canceled. The `ChainScheduler.cancelChain()` uses depth-first traversal to recursively cancel all dependents:

```
  Step 1: SUCCEEDED
  Step 2: FAILED (permanent)
  Step 3: CANCELED (cascaded)
  Step 4: CANCELED (cascaded)
```

This prevents executing steps that depend on data from a step that never completed.

## Passing a result

```java
scheduler.enqueue(service::generate)
    .thenWithResult((Report report) -> service.use(report))
    .submit();

scheduler.enqueue(service::generate)
    .thenOnSuccessWithResult(service::use)
    .submit();
```

A chain step receives the immediately preceding result. A success branch receives the root's result. Use a typed lambda or a method reference because an untyped lambda infers `Object`. A null result works for reference parameters. A primitive parameter fails before invocation without retry.

The same commit that finishes the earlier job copies its whole result into the follow-up's arguments. Retries, archiving and cleanup of the earlier job cannot change that copy. For large data, use your own storage and return only an ID.

The default result limit is 65,536 bytes (`ratchet.jobs.max-result-bytes`). The whole follow-up payload including captured arguments must fit in 100 KiB by default (`ratchet.payload.max-payload-kb`). Batch success callbacks have separate limits for the combined result (`ratchet.jobs.max-result-bytes` at batch reduction) and captured arguments (the payload limit at callback submission).

When Ratchet cannot pass the result, it logs an error, stores the earlier job's success as usual and makes the follow-up due without the result. This happens when the result was truncated, when the database refused to store it, when it cannot be decrypted for good, or when the follow-up's payload with the result would be too large. The node that picks up the follow-up sends it to the dead letter queue without running it and cancels later steps. Retrying cannot recover the missing value.

A follow-up whose own stored data cannot be read at the moment the earlier job succeeds, for example because its encryption key was removed, also becomes due without the result. Ratchet logs an error for it too. Ratchet cannot tell whether such a follow-up takes the result, so it does not send it to the dead letter queue at this point. If the node that picks it up still cannot read it, the follow-up fails as any job whose stored data cannot be read. See [Stored data of a job cannot be read](../troubleshooting/common-issues.md#stored-data-of-a-job-cannot-be-read). If it can be read by then, for example because the key was restored, and it takes the result, it goes to the dead letter queue without running. A follow-up that does not take the result runs as usual.

It is different when a newer Ratchet version wrote the follow-up, or when the key service does not answer while Ratchet reads it. Then the success write waits and is tried again, as described in [When the success write has to wait](./execution-model.md#when-the-success-write-has-to-wait). This wait applies only when none of the follow-up's encrypted values (its payload, callbacks and parameters) has a removed key or another permanent decryption failure. If one has, the follow-up cannot be read, as described above.

## Conditional branching

Workflows extend chains with conditions. Instead of always executing the next step, the engine evaluates predicates against the job's result:

```java
scheduler.enqueue(() -> analyzeData(dataId))
    .thenOnSuccess(() -> archiveResults(dataId))
    .thenOnFailure(() -> notifyAdmins(dataId))
    .submit();
```

### Branching API

| Method | Condition | Description |
|--------|-----------|-------------|
| `thenOnSuccess(task)` | SUCCESS | Execute if parent succeeds |
| `thenOnFailure(task)` | FAILURE | Execute if parent fails permanently |
| `when(predicate, task)` | CUSTOM | Execute based on `JobResult` predicate |
| `when(predicate, task, priority)` | CUSTOM | Same, with evaluation priority |
| `whenResult(function, task)` | RESULT_VALUE | Execute based on return value |
| `branch(condition, task, desc)` | Any | Full control with description |

### Success/failure branching

The simplest conditional pattern:

```java
scheduler.enqueue(() -> paymentService.charge(invoiceId))
    .thenOnSuccess(() -> fulfillmentService.ship(invoiceId))
    .thenOnFailure(() -> customerService.notifyPaymentFailed(invoiceId))
    .submit();
```

Both `thenOnSuccess` and `thenOnFailure` create `WorkflowBranch` objects with `WorkflowCondition.success()` and `WorkflowCondition.failure()` respectively.

### Result-based branching

Branch based on the actual return value of a job:

```java
public final class ApplicantScoreConditions {
    public static boolean qualifiesForAutoApproval(Integer score) {
        return score > 750;
    }

    public static boolean requiresAutoReject(Integer score) {
        return score < 500;
    }

    public static boolean requiresManualReview(Integer score) {
        return score >= 500 && score <= 750;
    }
}

scheduler.enqueue(() -> scoringService.calculateScore(applicantId))
    .whenResult(ApplicantScoreConditions::qualifiesForAutoApproval,
                () -> autoApprove(applicantId))
    .whenResult(ApplicantScoreConditions::requiresAutoReject,
                () -> autoReject(applicantId))
    .whenResult(ApplicantScoreConditions::requiresManualReview,
                () -> manualReview(applicantId))
    .submit();
```

The `whenResult` method creates a `RESULT_VALUE` condition. The method reference receives the job's return value (not the full `JobResult`) and must resolve to a single public method call.

### Custom conditions on JobResult

For more complex conditions that need access to execution metadata:

```java
public final class EtlWorkflowConditions {
    public static boolean isSlowSuccess(JobResult<?> result) {
        return result.isSuccess()
            && result.getExecutionTimeMsOrZero() > 30_000;
    }

    public static boolean isTimeoutFailure(JobResult<?> result) {
        String error = result.getError();
        return result.isFailure()
            && error != null
            && error.contains("timeout");
    }
}

scheduler.enqueue(() -> etlService.processFile(fileId))
    .when(EtlWorkflowConditions::isSlowSuccess,
          () -> performanceService.flagSlowJob(fileId))
    .when(EtlWorkflowConditions::isTimeoutFailure,
          () -> retryWithLargerTimeout(fileId))
    .submit();
```

The predicate receives the full `JobResult<T>` object with:

| Method | Description |
|--------|-------------|
| `isSuccess()` / `isFailure()` | Completion status |
| `getValue()` | Return value (generic typed) |
| `getError()` | Error message |
| `getException()` | Full exception |
| `getExecutionTimeMs()` / `getExecutionTimeMsOrZero()` | Execution duration |
| `getStartTime()` / `getEndTime()` | Timing data |
| `getMetadata(key)` | Custom key-value pairs |

### Priority-based evaluation

When multiple conditions might match, priority controls evaluation order:

```java
public final class DocumentWorkflowConditions {
    public static boolean isUrgent(JobResult<String> result) {
        return "URGENT".equals(result.getValue());
    }
}

scheduler.enqueue(() -> classifyDocument(docId))
    // Priority 0 (default) -- evaluated first
    .when(DocumentWorkflowConditions::isUrgent,
          () -> escalateToManager(docId))
    // Priority 1 -- evaluated second
    .when(JobResult::isSuccess,
          () -> archiveDocument(docId),
          1)
    .submit();
```

Lower priority values are evaluated first. Branches with the same priority are evaluated in builder registration order. The first matching branch fires; all remaining branch jobs are canceled. This is exclusive routing, not fan-out.

## WorkflowCondition types

The `WorkflowCondition` record supports these condition types:

### Job-level conditions

| Type | Factory Method | Expression | Description |
|------|---------------|------------|-------------|
| `SUCCESS` | `WorkflowCondition.success()` | none | Job completed successfully |
| `FAILURE` | `WorkflowCondition.failure()` | none | Job failed permanently |
| `CUSTOM` | `WorkflowCondition.custom(predicate)` | `SerializablePredicate<JobResult<T>>` | Custom predicate on full JobResult |
| `RESULT_VALUE` | `WorkflowCondition.result(function)` | `SerializableFunction<T, Boolean>` | Predicate on return value only |

### Batch-level conditions

| Type | Factory Method | Expression | Description |
|------|---------------|------------|-------------|
| `BATCH_SUCCESS` | `WorkflowCondition.batchSuccess()` | none | All children succeeded |
| `BATCH_FAILURE` | `WorkflowCondition.batchFailure()` | none | One or more children failed |
| `BATCH_SUCCESS_RATE` | `WorkflowCondition.successRate(0.95)` | `Double` (0.0-1.0) | Success rate meets threshold |
| `BATCH_FAILURE_COUNT` | `WorkflowCondition.failureCount(5)` | `Integer` | Failure count within limit |
| `BATCH_CUSTOM` | `WorkflowCondition.batchCustom(pred)` | `SerializablePredicate<BatchContext>` | Custom predicate on BatchContext |

### Using conditions directly

For full control, use the `branch()` method with a `WorkflowCondition`:

```java
public final class BatchProcessingConditions {
    public static boolean isFastSuccess(JobResult<?> result) {
        return result.isSuccess()
            && result.getExecutionTimeMsOrZero() < 5_000;
    }
}

scheduler.enqueue(() -> processBatch(batchId))
    .branch(
        WorkflowCondition.custom(BatchProcessingConditions::isFastSuccess),
        () -> fastPathService.optimize(batchId),
        "Optimize if processing was fast")
    .branch(
        WorkflowCondition.failure(),
        () -> manualReviewService.flag(batchId),
        "Flag for manual review on failure")
    .submit();
```

## Batch workflows

Batch-level conditions are used on `BatchBuilder` and `StreamingBatchBuilder`:

```java
public final class MigrationBatchConditions {
    public static boolean needsPartialRecovery(BatchContext ctx) {
        return ctx.isComplete()
            && ctx.failedItems() > 0
            && ctx.successRate() > 0.9;
    }

    public static boolean isLargeMigration(BatchContext ctx) {
        return ctx.completedItems() > 10_000;
    }
}

scheduler.enqueueBatch("Migration")
    .forEach(records, record -> migrate(record))

    .thenOnBatchSuccess(() -> certify())
    .thenOnBatchFailure(() -> rollback())

    .thenWhenSuccessRate(0.99, () -> sendHighQualityReport())
    .thenWhenFailureCount(100, () -> escalate())

    .thenWhenBatch(
        MigrationBatchConditions::needsPartialRecovery,
        () -> partialRecovery())

    .thenBranch(
        WorkflowCondition.batchCustom(
            MigrationBatchConditions::isLargeMigration, 1),
        () -> analyticsService.recordLargeBatch(),
        "Track large migrations")

    .submit();
```

## Workflow evaluation

When a job completes, the `WorkflowScheduler`:

1. Loads all `WorkflowConditionEntity` rows linked to the job
2. Sorts conditions by priority (lower numbers first), then by builder registration order
3. Evaluates each condition against the job's result or batch context
4. For the first matching condition, releases the pre-created WORKFLOW_BRANCH job (sets its `scheduled_time = now`) and cancels all other branch jobs
5. If no conditions match and the job has chain dependents, falls back to linear chain scheduling

The `WorkflowConditionEvaluator` handles the actual evaluation by loading the stored predicate payload and invoking it with the appropriate context (`JobResult`, return value, or `BatchContext`).

### When a condition throws

If a condition is loaded and then throws an exception, Ratchet logs the error and treats the condition as not
matched. It goes on with the next condition, so a later branch can run. Catch exceptions inside the
condition if you want another result.

A `LinkageError`, such as `NoClassDefFoundError`, and a `TypeNotPresentException` are different. They usually
mean that a class the condition needs is missing on this node, so Ratchet stops there and no conditional
branch runs. See [Jobs and batches with workflow conditions](../deployment/rolling-upgrades.md#jobs-and-batches-with-workflow-conditions).

### When a condition cannot be loaded

A node may not have the class or method of a condition, for example an old node during a rolling
deployment. Ratchet does not treat that as "not matched", because another branch would then run by mistake.
The job waits for a node that has the code, for 1 hour by default, before its body runs. A finished batch stays
open in the same way.

After that time the body runs anyway. If an earlier condition matches, its branch runs. If Ratchet reaches the
condition that it cannot load, the route is undecided: no conditional branch runs, and the branches that could not
be decided are canceled with an error that names the job, the branch and the missing code. The job keeps its own
result, and its `.then()` steps still run. `retryJob` does not bring the canceled branches back.
See [Jobs and batches with workflow conditions](../deployment/rolling-upgrades.md#jobs-and-batches-with-workflow-conditions).

### Serialization of conditions

All condition expressions must be `Serializable` because Ratchet analyzes them at submission time and stores a portable `JobPayload` descriptor in the `WorkflowConditionEntity`. The expression must reduce to one public method call:

```java
public final class ScoreConditions {
    public static boolean isHighScore(Double score) {
        return score > 0.8;
    }
}

.whenResult(ScoreConditions::isHighScore, () -> handleHighScore())
```

The predicate is stored as JSON describing the target class, method, signature, and captured arguments. The branch task is stored using the same job-payload mechanism used for normal scheduled work.

This is why the API uses `SerializablePredicate` and `SerializableFunction` rather than plain Java functional interfaces. Put comparison logic, compound boolean expressions, and null checks inside a public helper method or CDI bean method, then pass that method reference or a single-call lambda.

## Combining chains and workflows

You can mix linear chains with conditional branches:

```java
scheduler.enqueue(() -> step1())
    .then(() -> step2())                          // Linear chain
    .thenOnSuccess(() -> step3OnSuccess())        // Branch on step1 success
    .thenOnFailure(() -> step3OnFailure())        // Branch on step1 failure
    .submit();
```

In this case:
- `step1` executes first
- `step2` executes when `step1` succeeds (linear chain)
- `step3OnSuccess` also runs when `step1` succeeds and can run alongside `step2`
- If `step1` fails permanently, `step3OnFailure` runs and `step2` is canceled

## Workflow patterns

### Error recovery pipeline

```java
public final class ImportWorkflowConditions {
    public static boolean hasWarnings(JobResult<?> result) {
        return result.isSuccess()
            && result.getMetadata("warnings", 0) > 0;
    }
}

scheduler.enqueue(() -> importService.importData(source))
    .thenOnSuccess(() -> validationService.validate(source))
    .thenOnFailure(() -> cleanupService.rollback(source))
    .when(ImportWorkflowConditions::hasWarnings,
          () -> reviewService.flagForReview(source))
    .submit();
```

### Sequential on success

Branch conditions use exclusive routing: only the first matching branch fires. To run multiple jobs after a parent succeeds, chain them with `.then()` rather than multiple `.thenOnSuccess()` calls:

```java
scheduler.enqueue(() -> orderService.process(orderId))
    .then(() -> inventoryService.reserve(orderId))
    .then(() -> billingService.invoice(orderId))
    .then(() -> notificationService.confirm(orderId))
    .submit();
```

Each step waits for the previous one to complete before running.

### Threshold-based escalation

```java
scheduler.enqueueBatch("SLA Check")
    .forEach(services, svc -> healthCheck(svc))
    .thenWhenSuccessRate(1.0, () -> log.info("All services healthy"))
    .thenWhenSuccessRate(0.9, () -> alertService.warn("Some services degraded"))
    .thenWhenFailureCount(5, () -> alertService.critical("Major outage"))
    .submit();
```

## Related

- [Job Types](./job-types.md) -- WORKFLOW_BRANCH and CHAIN_STEP execution types
- [Batches](./batches.md) -- Batch-level workflow conditions
- [Job Lifecycle](./job-lifecycle.md) -- How workflow branches follow the state machine
- [Persistence](./persistence.md) -- WorkflowConditionEntity storage
