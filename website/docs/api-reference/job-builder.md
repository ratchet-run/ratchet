---
sidebar_position: 3
title: JobBuilder Reference
description: Complete reference for the JobBuilder fluent API for configuring and submitting individual jobs.
---

# JobBuilder

Fluent builder API for creating and configuring individual jobs. `JobBuilder` is obtained from [`JobSchedulerService.enqueue()`](./job-scheduler-service#enqueue) or [`schedule()`](./job-scheduler-service#schedule) and provides methods for retry policies, priorities, timeouts, workflows, callbacks, tags, and parameters.

**Package:** `run.ratchet.api`
**Type:** Interface

## Basic usage

```java
JobHandle handle = scheduler.enqueue(() -> orderService.process(orderId))
    .withPriority(JobPriority.HIGH)
    .withMaxRetries(3)
    .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(10))
    .withTimeout(Duration.ofMinutes(5))
    .withTags("order-processing", "customer-123")
    .withParam("orderId", String.valueOf(orderId))
    .onSuccess(ctx -> orderEvents.processed(ctx, orderId))
    .onFailure((ctx, error) -> alertService.sendAlert(ctx, error))
    .submit();
```

## Configuration methods

### withPriority

```java
JobBuilder withPriority(JobPriority priority)
```

Sets the execution priority. Higher priority jobs are executed before lower priority ones when multiple jobs are queued. This setting also applies to the job's chain steps and workflow branches.

**Parameters:**
- `priority` -- the priority level. One of `LOWEST`, `LOW`, `NORMAL` (default), `HIGH`, `CRITICAL`.

```java
scheduler.enqueue(() -> criticalService.process())
    .withPriority(JobPriority.CRITICAL)
    .submit();
```

### withMaxRetries

```java
JobBuilder withMaxRetries(int retries)
```

Sets the maximum number of retry attempts after failure. The default is 0 (no retries). This setting also applies to the job's chain steps and workflow branches.

**Parameters:**
- `retries` -- maximum retry count. Must be non-negative.

```java
scheduler.enqueue(() -> externalApi.call())
    .withMaxRetries(5)
    .submit();
```

### withBackoff

```java
JobBuilder withBackoff(BackoffPolicy policy, Duration param)
```

Configures the backoff strategy applied between retry attempts. Only relevant when `maxRetries > 0`. This setting also applies to the job's chain steps and workflow branches.

**Parameters:**
- `policy` -- the backoff strategy: `NONE` (immediate retry), `FIXED` (constant delay), or `EXPONENTIAL` (doubling delay).
- `param` -- the base delay duration. For `FIXED`, this is the constant delay. For `EXPONENTIAL`, this is the initial delay.

```java
// Exponential backoff starting at 2 seconds
scheduler.enqueue(() -> paymentService.charge(amount))
    .withMaxRetries(4)
    .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(2))
    .submit();
// Retries at: 2s, 4s, 8s, 16s
```

### withTimeout

```java
JobBuilder withTimeout(Duration timeout)
```

Sets the maximum execution duration of the job body. Jobs exceeding this limit are forcibly terminated and marked as failed. The limit does not cover the [wait for the success write](../concepts/execution-model.md#when-the-success-write-has-to-wait) after the body returns. This setting also applies to the job's chain steps and workflow branches.

**Parameters:**
- `timeout` -- the maximum execution duration. `Duration.ZERO` clears the timeout, so the job uses `ratchet.timeout.default-sla-seconds`.

```java
scheduler.enqueue(() -> longRunningImport.execute())
    .withTimeout(Duration.ofMinutes(30))
    .submit();
```

### withTags

```java
JobBuilder withTags(String... tags)
```

Adds one or more tags to the job. Tags are trimmed, converted to lowercase, and stored only if non-null and non-blank. Tags enable filtering and categorization.

**Parameters:**
- `tags` -- one or more tag strings.

```java
scheduler.enqueue(() -> reportService.generate(reportId))
    .withTags("reports", "finance", "q4-2024")
    .submit();
```

### withParam

```java
JobBuilder withParam(String key, String value)
```

Adds a key-value parameter accessible during execution via [`JobContext.param()`](./job-context#param). Parameters provide lightweight configuration without serializing complex objects.

**Parameters:**
- `key` -- parameter key. Must not be null or blank.
- `value` -- parameter value. Must not be null.

```java
scheduler.enqueue(() -> emailService.send())
    .withParam("recipient", "user@example.com")
    .withParam("template", "welcome")
    .submit();

// Inside the job:
// String recipient = JobContext.current().param("recipient");
```

### withResource

```java
JobBuilder withResource(String resourceName)
```

Specifies a shared resource that this job requires. The job will acquire a permit from the resource pool before execution. If no permits are available, the job is rescheduled with a delay.

This limits concurrent access to shared resources regardless of job type (e.g., capping concurrent API calls to a payment gateway at 5 total).

**Parameters:**
- `resourceName` -- the name of the resource to acquire. If null or blank, no resource limiting is applied. Other names are trimmed and must be at most 100 printable ASCII characters; anything else throws `IllegalArgumentException` here.

The resource needs a limit before you submit. Set one with [`setResourceLimit`](./job-scheduler-service.md#setresourcelimit). Otherwise `submit()` throws `ResourceNotConfiguredException` and writes nothing. A store without the `ResourcePermitStore` capability makes `submit()` throw `UnsupportedOperationException` instead.

```java
scheduler.setResourceLimit(ResourceLimit.of("payment-api", 5)); // once, at start-up

scheduler.enqueue(() -> paymentGateway.charge(paymentId))
    .withResource("payment-api")
    .submit();
```

### withIdempotencyKey

```java
JobBuilder withIdempotencyKey(String key)
```

Overrides the auto-generated idempotency key. By default, a UUID is generated at builder creation time. A custom idempotency key is **globally unique** -- once used, that key is consumed forever, preventing duplicate job creation.

When submissions race on the same key, the loser waits until the winner's transaction ends and returns the original handle if it commits. If the winner rolls back, submission can proceed. The caller's transaction stays usable. This duplicate-key guarantee applies only to the submission's own key check. A duplicate key raised by other work inside the submission is rethrown as `IllegalStateException` with the original as its cause, so the transaction rolls back. If the winner commits but the original job cannot be looked up, the loser throws `DuplicateIdempotencyKeyException` instead, and the caller's transaction still stays usable. If the two submissions also share a business key, a lookup that finds no job throws `DuplicateBusinessKeyException` and the caller's transaction stays usable. A lookup that fails throws `RatchetTransientStoreException` and marks the transaction rollback-only. On MySQL the wait is bounded by `innodb_lock_wait_timeout`. If the wait times out, submission throws `RatchetTransientStoreException` and marks the caller's transaction rollback-only. Roll it back and retry in a new transaction. With the MongoDB store, the winner's job write commits in its own transaction, so rolling back the winner's caller transaction does not release the key, and the loser returns the original handle. Task execution remains at least once.

**Parameters:**
- `key` -- the idempotency key. If null or blank, keeps the auto-generated UUID. After trimming, it must contain at most 36 printable ASCII characters (`U+0020` through `U+007E`). Any other key throws `IllegalArgumentException` from this method. Hash a longer or non-ASCII natural key to a 36-character value first.

**Difference from `withBusinessKey`:**
- `idempotencyKey` is UNIQUE globally -- once used, that key is consumed forever.
- `businessKey` only blocks active (PENDING/RUNNING/PAUSED/WAITING) jobs -- allows re-runs after completion.

```java
// Webhook handler: same delivery ID = same job forever
scheduler.enqueue(() -> webhookHandler.process(payload))
    .withIdempotencyKey(webhookDeliveryId)
    .submit();
```

### withBusinessKey

```java
JobBuilder withBusinessKey(String key)
```

Sets a business key for preventing concurrent execution against the same entity. An active job (PENDING, RUNNING, PAUSED, or WAITING) holding the key causes `submit()` to throw `DuplicateBusinessKeyException`. Retrying does not help until the holder frees the key. Most jobs free it when they reach a terminal state. A RUNNING job that is cancelled becomes CANCELED at once but keeps the key until its body ends, so `submit()` can still throw while the holder shows CANCELED. See [Cancelling a running job](../concepts/execution-model.md#cancelling-a-running-job).

Use [`findBusinessKeyHolder`](./job-scheduler-service#business-key-lookup) to inspect the current holder before submitting.

Ratchet checks and reserves the business key before writing anything. `DuplicateBusinessKeyException` leaves the caller's transaction usable, so the caller can catch it and commit its own work. This applies to an active job found up front, a recurring holder, a holder that committed during the caller's transaction, and a concurrent winner. A losing submission waits until the winner's transaction ends. It then throws, or succeeds if the winner rolled back. With a custom idempotency key matching the winner's, it returns the winner's handle instead. Only the submission's own key check leaves the transaction usable. A duplicate key raised by other work inside the submission is rethrown as `IllegalStateException` with the original as its cause, so the transaction rolls back.

`DuplicateIdempotencyKeyException` leaves the caller transaction usable; it escapes submission only when the original handle cannot be resolved. `RatchetTransientStoreException` leaves the transaction rollback-only. If the lookup after a business-key conflict fails, Ratchet throws `RatchetTransientStoreException`; retry in a fresh transaction. A MySQL deadlock victim when two or more submissions wait on a winner that rolls back also needs a fresh transaction. So does a PostgreSQL serialization failure when the caller runs above READ COMMITTED.

On MySQL and SQL Server, after the store reports the conflict, the caller keeps a lock on the holder's key until its transaction ends. The holder's completion waits for that lock. Keep the caller's transaction short.

**Parameters:**
- `key` -- the business key. If null or blank, no concurrent execution blocking is applied. After
  trimming, it may contain up to 255 printable ASCII characters (`U+0020` through `U+007E`). Ratchet
  rejects longer or non-ASCII keys instead of leaving a store to truncate or convert them.

```java
// Only one sync per user at a time, re-runs allowed after completion
scheduler.enqueue(() -> syncService.syncUser(userId))
    .withBusinessKey("sync-user-" + userId)
    .submit();
```

### immediate

```java
JobBuilder immediate()
```

Marks the job for immediate execution notification. The scheduler publishes a wakeup to all cluster nodes, bypassing the normal adaptive polling delay.

Jobs with `CRITICAL` priority or zero delay are automatically treated as immediate. Use this method explicitly when you need immediate behavior for other configurations.

```java
scheduler.enqueue(() -> urgentService.handle(alert))
    .immediate()
    .submit();
```

### virtual

```java
JobBuilder virtual()
```

Routes the job to the virtual-thread executor pool (`ExecutorTargets.VIRTUAL`). Mutually exclusive with [`platform()`](#platform); the last call wins. If you call neither, the job runs on the deployment's default threading mode.

A target selects a pool, not a guarantee about thread type: the container decides what backs each pool. If no virtual executor is configured, a virtual-targeted job falls back to the platform pool, recorded with a metric and a one-time warning. Because a node only claims work it has a pool for, execution targets also shape which jobs a node picks up.

```java
scheduler.enqueue(() -> externalApi.fetchAll(batchId))
    .virtual()
    .submit();
```

### platform

```java
JobBuilder platform()
```

Routes the job to the platform-thread executor pool (`ExecutorTargets.PLATFORM`), which is always present. Mutually exclusive with [`virtual()`](#virtual); the last call wins.

```java
scheduler.enqueue(() -> reportService.render(reportId))
    .platform()
    .submit();
```

### awaitSignal

```java
JobBuilder awaitSignal(String signalKey, Duration timeout)
```

Creates the job in `WAITING` status instead of making it immediately eligible for execution. The job stays blocked until a matching signal is delivered through [`JobSchedulerService.deliverSignal()`](./job-scheduler-service#signal-delivery-methods). If the signal is not delivered before `timeout`, Ratchet fails the job with `SignalTimeoutException`.

**Parameters:**
- `signalKey` -- named signal used for broadcast delivery. Use stable domain keys such as `order:123:approved`.
- `timeout` -- maximum time to wait for the signal. Must be positive.

```java
scheduler.enqueue(() -> approvalService.continueOrder(orderId))
    .awaitSignal("order:" + orderId + ":approved", Duration.ofHours(24))
    .withTags("approval", "orders")
    .submit();

// Later, from an admin action or another workflow:
scheduler.deliverSignal(
    "order:" + orderId + ":approved",
    SignalDecision.approved("approved-by-manager"));
```

Inside the waiting job, read the payload through [`JobContext.signalPayload()`](./job-context#signalpayload):

```java
public void continueOrder(UUID orderId) {
    SignalDecision decision = JobContext.current().signalPayload(SignalDecision.class);
    if (decision != null && decision.isRejected()) {
        throw new OrderRejectedException(decision.rejectionReason());
    }
    fulfillment.start(orderId);
}
```

### withEncryptedPayload

```java
JobBuilder withEncryptedPayload()
```

Opts this job in to payload encryption at rest. Its protected surfaces, the job payload and result, are encrypted before they are stored, while routing and bookkeeping columns stay in cleartext so the job is still claimable and queryable. This is the per-job equivalent of the deployment-wide switch on `RatchetOptions`, described in the [Payload Encryption](../advanced/payload-encryption) guide.

Encryption takes effect only when the deployment has a `PayloadEncryption` engine and a `KeyProvider` installed. Without them, an opted-in job fails when it is submitted rather than persisting data it was asked to protect. Enabling encryption globally with nothing installed is a startup-time failure instead.

```java
scheduler.enqueue(() -> billingService.charge(cardToken))
    .withEncryptedPayload()
    .submit();
```

See the [Payload Encryption](../advanced/payload-encryption) guide for setup, engine choice, and key rotation.

## Callback methods

### onSuccess

```java
JobBuilder onSuccess(SerializableConsumer<JobContext> s)
```

Registers a callback invoked after successful job completion. The callback receives the [`JobContext`](./job-context) of the completed job.

Use a method reference to a public static or CDI bean method, or make exactly one public method call in the lambda. Pass `ctx` straight through and read it inside that method. Captured values may also be passed.

**Parameters:**
- `s` -- success callback accepting a `JobContext`.

```java
scheduler.enqueue(() -> importService.importData(batchId))
    .onSuccess(completionService::completed)
    .submit();
```

### onFailure

```java
JobBuilder onFailure(SerializableBiConsumer<JobContext, Throwable> f)
```

Registers a callback invoked after terminal failure. It receives the live `JobContext` and the exception from the final attempt. Hard timeouts supply a `TimeoutException`. Signal timeouts supply a `SignalTimeoutException`.

Use a method reference to a public static or CDI bean method, or make exactly one public method call in the lambda. Pass `ctx` and `error` straight through. Read their values inside that method.

Runs when the job ends FAILED through:

- The final attempt fails, or a non-retryable failure occurs (including an undecryptable signal payload).
- Failure handling itself fails and the last-resort path commits FAILED; the callback receives the original failure.
- A hard timeout occurs on the final attempt (TimeoutException), on the watchdog thread.
- A signal wait times out with no retries left (SignalTimeoutException), on the signal-timeout scanner thread.
- The node retry buffer exceeds its hard cap and the claimed job is dead-lettered (IllegalStateException), on the polling thread or retry-buffer drainer thread.

Does not run when:

- The job is canceled: it ends CANCELED, not FAILED.
- Orphan recovery returns the job to PENDING; a later run may fail and run the callback.
- A job row cannot be decrypted when loaded: the encrypted job payload, parameters, and callback payloads load as one unit, so the callback payload is unavailable.

The callback runs at most once per terminal FAILED transition, after that transition commits. An admin retry resets the FAILED job to PENDING, so a later failure can run the callback again. An exception or error thrown by the callback is logged and reported as a JobCallbackFailedEvent without changing the job outcome.

**Parameters:**
- `f` -- failure callback accepting a `JobContext` and `Throwable`.

```java
scheduler.enqueue(() -> riskyService.execute())
    .onFailure(alertService::pageFailure)
    .submit();
```

## Workflow methods

### then

```java
JobBuilder then(SerializableCheckedRunnable next)
```

Adds a task to the sequential chain. Chain tasks execute in order after the primary task completes successfully. If any task in the chain fails, subsequent tasks are not executed (unless configured with workflow branches).

**Parameters:**
- `next` -- the next task in the chain. Must not be null.

```java
scheduler.enqueue(() -> validateData())
    .then(() -> processData())
    .then(() -> generateReport())
    .then(() -> sendNotification())
    .submit();
```

### thenWithResult and thenOnSuccessWithResult

```java
<T> JobBuilder thenWithResult(SerializableCheckedConsumer<T> next)
<T> JobBuilder thenOnSuccessWithResult(SerializableCheckedConsumer<T> next)
```

`thenWithResult` receives the preceding chain step's return value. The first step receives the root's result. `thenOnSuccessWithResult` receives the root's result if that branch wins.

```java
scheduler.enqueue(service::generate).thenWithResult(service::use).submit();
scheduler.enqueue(service::generate)
    .thenOnSuccessWithResult((Report report) -> service.use(report))
    .submit();
```

An untyped lambda infers `Object`. Use an explicit parameter type or a method reference. Pass the result once as an argument. You can also capture values, as in `(Report r) -> service.use(r, orderId)`. Submission rejects a void producer, incompatible declared types and calls on the result itself such as `Report::archive`.

Completion copies the whole value into the follow-up job. Retries keep that copy even if the earlier job is deleted. If the result is truncated (`ratchet.jobs.max-result-bytes`, default 65,536 bytes), permanently unreadable, or the complete payload exceeds `ratchet.payload.max-payload-kb` (default 100 KiB), the follow-up goes to the dead letter queue without running and later chain steps are canceled. Store large data yourself and pass only its ID.

### thenOnSuccess

```java
JobBuilder thenOnSuccess(SerializableCheckedRunnable next)
```

Schedules a **separate job** to execute if the current job succeeds. This creates a workflow branch with a `SUCCESS` condition. Unlike `then()`, this creates an independent job, not a chain step. The branch inherits the root job's priority, retries, backoff and timeout, like chain steps.

**Parameters:**
- `next` -- the task to execute on success as a separate job.

```java
scheduler.enqueue(() -> processPayment(orderId))
    .thenOnSuccess(() -> sendReceipt(orderId))
    .thenOnFailure(() -> refundPayment(orderId))
    .submit();
```

### thenOnFailure

```java
JobBuilder thenOnFailure(SerializableCheckedRunnable next)
```

Schedules a **separate job** to execute if the current job fails (after all retries are exhausted). This creates a workflow branch with a `FAILURE` condition. The branch inherits the root job's priority, retries, backoff and timeout, like chain steps.

**Parameters:**
- `next` -- the task to execute on failure as a separate job.

```java
scheduler.enqueue(() -> processPayment(orderId))
    .thenOnFailure(() -> alertTeam(orderId))
    .submit();
```

### when

```java
<T> JobBuilder when(
    SerializablePredicate<JobResult<T>> condition,
    SerializableCheckedRunnable next)
```

Schedules a job to execute when a custom condition is met. The condition receives the full [`JobResult<T>`](./job-result) of the current job. Workflow routing is exclusive: the first matching branch runs and all remaining sibling branches are canceled. Equal priorities preserve registration order. The branch inherits the root job's priority, retries, backoff and timeout, like chain steps.

**Type Parameters:**
- `T` -- the type of the job result.

**Parameters:**
- `condition` -- predicate evaluated against the `JobResult`.
- `next` -- the task to execute when the condition is true.

```java
public final class DataAnalysisConditions {
    public static boolean isSlowSuccess(JobResult<?> result) {
        return result.isSuccess()
            && result.getExecutionTimeMsOrZero() > 60_000;
    }
}

scheduler.enqueue(() -> analyzeData())
    .when(DataAnalysisConditions::isSlowSuccess,
          () -> alertSlowExecution())
    .when(JobResult::isFailure,
          () -> notifyAdmins())
    .submit();
```

Custom workflow predicates are analyzed at submission time and stored as `JobPayload` JSON. Put compound logic in a public helper method or CDI bean method, then pass a method reference or a single-call lambda.

### when (with priority)

```java
<T> JobBuilder when(
    SerializablePredicate<JobResult<T>> condition,
    SerializableCheckedRunnable next,
    int priority)
```

Same as `when()` but with an explicit evaluation priority. Lower priority numbers are evaluated first, equal priorities preserve registration order, and only the first matching branch runs.

**Parameters:**
- `condition` -- predicate evaluated against the `JobResult`.
- `next` -- the task to execute when the condition is true.
- `priority` -- evaluation priority (lower = higher priority, default is 0).

```java
scheduler.enqueue(() -> processOrder())
    .when(JobResult::isSuccess, () -> confirmOrder(), 0)    // evaluated first
    .when(JobResult::isFailure, () -> cancelOrder(), 1)     // evaluated second
    .submit();
```

### whenResult

```java
<T> JobBuilder whenResult(
    SerializableFunction<T, Boolean> condition,
    SerializableCheckedRunnable next)
```

Schedules a job based on the **return value** of the current job. The condition function receives only the value, not the full `JobResult`. As with `when()`, only the first matching branch runs; the scheduler cancels its siblings. The branch inherits the root job's priority, retries, backoff and timeout, like chain steps.

**Type Parameters:**
- `T` -- the type of the job's return value.

**Parameters:**
- `condition` -- function that evaluates the return value and returns a boolean.
- `next` -- the task to execute when the condition returns true.

```java
public final class StockConditions {
    public static boolean isHighStock(Integer stock) {
        return stock > 100;
    }

    public static boolean isLowStock(Integer stock) {
        return stock > 0 && stock <= 100;
    }

    public static boolean isOutOfStock(Integer stock) {
        return stock == 0;
    }
}

scheduler.enqueue(() -> inventoryService.checkStock(itemId))
    .whenResult(StockConditions::isHighStock, () -> placeOrder(itemId))
    .whenResult(StockConditions::isLowStock, () -> alertLowStock(itemId))
    .whenResult(StockConditions::isOutOfStock, () -> markOutOfStock(itemId))
    .submit();
```

### branch

```java
JobBuilder branch(WorkflowCondition condition,
                  SerializableCheckedRunnable next,
                  String description)
```

Adds a workflow branch with an explicit [`WorkflowCondition`](./workflow-condition) and a human-readable description for monitoring and debugging. Branches are evaluated by lower-numbered priority first and then by registration order. The first match runs and all remaining siblings are canceled. The branch inherits the root job's priority, retries, backoff and timeout, like chain steps.

**Parameters:**
- `condition` -- the workflow condition determining when this branch fires.
- `next` -- the task to execute.
- `description` -- human-readable description for logs and dashboards.

```java
public final class MetricsConditions {
    public static boolean isSlowJob(JobResult<?> result) {
        return result.getExecutionTimeMsOrZero() > 30_000;
    }
}

scheduler.enqueue(() -> analyzeMetrics())
    .branch(WorkflowCondition.custom(MetricsConditions::isSlowJob),
            () -> alertSlowJob(),
            "Alert ops when analysis takes over 30 seconds")
    .submit();
```

## Submission

### submit

```java
JobHandle submit()
```

Submits the configured job (including the primary task, chain tasks, and workflow branches) to the scheduler for persistence and execution.

**Returns:** a [`JobHandle`](./job-scheduler-service#jobhandle) containing the unique job ID.

```java
JobHandle handle = scheduler.enqueue(() -> processData())
    .withMaxRetries(3)
    .submit();

log.info("Submitted job {}", handle.id());
```

## Accessor methods

These methods allow reading the configured state of a builder. They are primarily used internally by the scheduler but are part of the public interface.

| Method | Return Type | Description |
|---|---|---|
| `task()` | `SerializableCheckedRunnable` | The primary task |
| `workflowBranches()` | `List<WorkflowBranch>` | Immutable list of workflow branches |
| `opts()` | `JobOptions` | Current immutable job options snapshot |
| `params()` | `Map<String, String>` | Unmodifiable parameter map |
| `tags()` | `List<String>` | Unmodifiable tag list |
| `resourceName()` | `String` | Resource name, or null if not set |
| `isImmediate()` | `boolean` | Whether immediate wakeup is requested |
| `onSuccess()` | `SerializableConsumer<JobContext>` | Success callback, or null |

## Example: complete configuration

```java
JobHandle handle = scheduler.enqueue(() -> paymentService.charge(orderId, amount))
    // Execution options
    .withPriority(JobPriority.HIGH)
    .withMaxRetries(3)
    .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(5))
    .withTimeout(Duration.ofMinutes(2))
    // Resource limiting
    .withResource("payment-gateway")
    // Identity
    .withBusinessKey("charge-" + orderId)
    .withIdempotencyKey(requestId)
    // Metadata
    .withTags("payments", "orders")
    .withParam("orderId", String.valueOf(orderId))
    .withParam("amount", amount.toString())
    // Callbacks
    .onSuccess(ctx -> orderEvents.paymentCharged(ctx, orderId))
    .onFailure((ctx, err) -> alertService.paymentFailed(ctx, err))
    // Workflow branches
    .thenOnSuccess(() -> fulfillmentService.startFulfillment(orderId))
    .thenOnFailure(() -> orderService.markPaymentFailed(orderId))
    // Immediate cluster notification
    .immediate()
    .submit();
```

## See also

- [JobSchedulerService Reference](./job-scheduler-service)
- [JobOptions Reference](./job-options)
- [WorkflowCondition Reference](./workflow-condition)
- [Functional Interfaces](./functional-interfaces)
