---
sidebar_position: 11
title: Functional Interfaces
description: Reference for all serializable functional interfaces used in job definitions, callbacks, and workflow conditions.
---

# Functional Interfaces

Ratchet defines six serializable functional interfaces for job tasks, callbacks, and workflow conditions. All extend both their `java.util.function` counterpart (where applicable) and `Serializable`, so Ratchet can analyze and persist job definitions in the job store.

**Package:** `run.ratchet.api`

## Why serializable?

Ratchet persists job definitions in a database. When you write:

```java
scheduler.enqueue(() -> orderService.process(orderId)).submit();
```

The lambda `() -> orderService.process(orderId)` must be serializable so Ratchet can inspect it, store a portable payload, and execute it later on another node. All functional interfaces in Ratchet extend `Serializable` to make this possible.

:::warning Method Reference Constraint
Job tasks and workflow condition predicates must contain **exactly one method invocation** (a single method reference or method call). A lambda that returns a value must return the result of that call. A lambda with more than one call fails at submission time with `IllegalArgumentException`, and inline boolean logic fails with `IllegalStateException`. This constraint applies to task-defining interfaces and to condition interfaces used by `when()`, `whenResult()`, and `thenWhenBatch()`.

Objects built inside a submission lambda are constructed by Ratchet on the submitting thread during `submit()`, before their values are stored as job arguments. If a constructor has side effects or depends on its caller (for example through `StackWalker`), call it before the lambda and capture the result. Such an object can only be an argument. A call on the object itself, such as `() -> new Mailer("example.com").send()`, is refused with `IllegalArgumentException`, because a job does not store that object. See [Instance methods run on a bean](#instance-methods-run-on-a-bean).

The arguments of the call can be literals, captured variables, or `int` arithmetic on them with `+`, `-`, `*`, `/` and `%`, such as `() -> service.retry(attempt + 1)`. Ratchet computes the result once, on the submitting thread, and stores it with the job. Compute other values first and capture them in a local variable, or pass them as method reference arguments. Examples are `long` or `double` arithmetic, string concatenation, comparisons, and a change of number type such as an `int` passed to a `long` parameter. A division by zero is refused with an `IllegalArgumentException`. Automatic boxing and unboxing count as method calls, so convert between `int` and `Integer` before the lambda too.

For complex logic, create a dedicated method in a CDI bean and reference it.
:::

## Instance methods run on a bean

A job stores the class, the method and the arguments of the call. It does not store the object that you call the method on, or any of its fields.

```java
Mailer mailer = new Mailer("example.com");
scheduler.enqueueNow(() -> mailer.send(orderId));
```

A worker runs this job on its own bean of the class `Mailer`. The value `"example.com"` is lost, with no error or warning. If the worker has no `Mailer` bean, the job fails when it runs and follows its retry policy. The same is true for the method reference `mailer::send`.

Submission accepts the job even if the submitting application has no `Mailer` bean, because the job can run in another application that has one.

Call the method on an injected bean, or use a static method, which needs no bean. In both cases, pass the state as arguments:

```java
@Inject Mailer mailer;

// An injected bean
scheduler.enqueueNow(() -> mailer.send("example.com", orderId));

// A static method
scheduler.enqueueNow(() -> Mailer.sendFrom("example.com", orderId));
```

## SerializableCheckedRunnable

The primary functional interface for defining job tasks. Extends `Serializable` and allows checked exceptions.

```java
@FunctionalInterface
public interface SerializableCheckedRunnable extends Serializable {
    void run() throws Exception;
}
```

**Used in:** `JobSchedulerService.enqueue()`, `schedule()`, `enqueueNow()`, `JobBuilder.then()`, workflow branches that take no arguments.

### Correct usage

```java
// Method reference
scheduler.enqueue(myService::processData).submit();

// Instance method reference
scheduler.enqueue(myService::sendEmail).submit();

// Single method call with parameters
scheduler.enqueue(() -> myService.process(userId)).submit();

// Single method call with multiple parameters
scheduler.enqueue(() -> reportService.generate(userId, reportType, startDate)).submit();
```

### Incorrect usage

```java
// WRONG -- multi-statement lambda
scheduler.enqueue(() -> {
    processData();
    updateDatabase();
}).submit();  // throws IllegalArgumentException

// WRONG -- multiple invocations
scheduler.enqueue(() -> {
    User user = userService.findById(userId);
    notificationService.send(user, message);
}).submit();  // throws IllegalArgumentException
```

### Workaround for complex logic

Wrap multi-step logic in a single method on a CDI bean:

```java
@ApplicationScoped
public class UserWorkflow {
    @Inject UserService userService;
    @Inject NotificationService notifications;

    public void processAndNotify(String userId) {
        User user = userService.findById(userId);
        userService.processData(user);
        notifications.send(user, "Processing complete");
    }
}

// Single method reference
scheduler.enqueue(() -> userWorkflow.processAndNotify(userId)).submit();
```

### Exception handling

Exceptions thrown from `run()` are caught by the executor and trigger:
1. Retry attempts based on job configuration
2. Backoff delays between retries
3. Dead letter queue processing after max retries exhausted
4. Failure callbacks if configured via `onFailure()`

## SerializableConsumer\<T>

Serializable variant of `java.util.function.Consumer<T>`. Accepts a single argument and returns no result.

```java
@FunctionalInterface
public interface SerializableConsumer<T> extends Consumer<T>, Serializable {
    void accept(T t);
}
```

**Used in:** `JobBuilder.onSuccess()` (as `SerializableConsumer<JobContext>`), `BatchBuilder.onProgress()` (as `SerializableConsumer<BatchContext>`), `BatchBuilder.forEach()`.

### Examples

```java
// Success callback
scheduler.enqueue(() -> processOrder(orderId))
    .onSuccess(this::handleSuccess)
    .submit();

// Batch progress monitoring
scheduler.enqueueBatch("Import")
    .forEach(records, record -> importRecord(record))
    .onProgress(ctx -> log.info("{}% complete", ctx.percentDone()))
    .submit();

// Method reference
scheduler.enqueue(() -> processOrder(orderId))
    .onSuccess(this::handleSuccess)
    .submit();

public void handleSuccess(JobContext ctx) {
    updateOrderStatus(ctx.param("orderId"), "COMPLETE");
}
```

## SerializableBiConsumer\<T, U>

Serializable variant of `java.util.function.BiConsumer<T, U>`. Accepts two arguments and returns no result.

```java
@FunctionalInterface
public interface SerializableBiConsumer<T, U> extends BiConsumer<T, U>, Serializable {
    void accept(T t, U u);
}
```

Callbacks use a public static or CDI bean method. A lambda must make exactly one public method call and pass `ctx` and `error` straight through. Read their values inside that method.

**Used in:** `JobBuilder.onFailure()` (as `SerializableBiConsumer<JobContext, Throwable>`).

### Examples

```java
// Failure callback with context and error
scheduler.enqueue(() -> riskyOperation())
    .onFailure((ctx, error) -> alertService.sendAlert(ctx, error))
    .submit();

// Method reference
scheduler.enqueue(() -> riskyOperation())
    .onFailure(this::handleFailure)
    .submit();

public void handleFailure(JobContext ctx, Throwable error) {
    log.error("Job {} failed", ctx.jobId(), error);
}
```

## SerializableFunction\<T, R>

Serializable variant of `java.util.function.Function<T, R>`. Accepts one argument and produces a result.

```java
@FunctionalInterface
public interface SerializableFunction<T, R> extends Function<T, R>, Serializable {
    R apply(T t);
}
```

**Used in:** `JobBuilder.whenResult()` (as `SerializableFunction<T, Boolean>`), `WorkflowCondition.result()`.

### Examples

```java
public final class ScoreConditions {
    public static boolean isHighPriority(Double score) {
        return score > 0.8;
    }

    public static boolean isLowPriority(Double score) {
        return score <= 0.5;
    }

    public static boolean hasGoldSubscription(UserData user) {
        return user.getSubscription() == Premium.GOLD;
    }
}

// Value-based workflow branching
scheduler.enqueue(() -> analyzeData())
    .whenResult(ScoreConditions::isHighPriority, () -> triggerHighPriority())
    .whenResult(ScoreConditions::isLowPriority, () -> triggerLowPriority())
    .submit();

// Complex value-based condition
scheduler.enqueue(() -> fetchUserData())
    .whenResult(ScoreConditions::hasGoldSubscription,
                () -> sendPremiumFeatures())
    .submit();

// Method reference for conditions
scheduler.enqueue(() -> checkInventory())
    .whenResult(this::isLowStock, () -> reorder())
    .submit();

public Boolean isLowStock(Integer stockLevel) {
    return stockLevel < 10;
}
```

## SerializablePredicate\<T>

Serializable variant of `java.util.function.Predicate<T>`. Accepts one argument and returns a boolean.

```java
@FunctionalInterface
public interface SerializablePredicate<T> extends Predicate<T>, Serializable {
    boolean test(T t);
}
```

**Used in:** `JobBuilder.when()` (as `SerializablePredicate<JobResult<T>>`), `BatchBuilder.thenWhenBatch()` (as `SerializablePredicate<BatchContext>`), `WorkflowCondition.custom()`, `WorkflowCondition.batchCustom()`.

### Examples

```java
public final class WorkflowPredicates {
    public static boolean isFastSuccess(JobResult<?> result) {
        return result.isSuccess()
            && result.getExecutionTimeMsOrZero() < 5_000;
    }

    public static boolean isTimeoutFailure(JobResult<?> result) {
        String error = result.getError();
        return result.isFailure()
            && error != null
            && error.contains("timeout");
    }

    public static boolean allSucceeded(BatchContext ctx) {
        return ctx.failedItems() == 0;
    }

    public static boolean needsRollback(BatchContext ctx) {
        return ctx.successRate() < 0.5;
    }

    public static boolean isCriticalBatch(BatchContext ctx) {
        return ctx.failedItems() > 10 || ctx.successRate() < 0.5;
    }
}

// Job result condition
scheduler.enqueue(() -> processData())
    .when(WorkflowPredicates::isFastSuccess,
          () -> log.info("Fast execution"))
    .when(WorkflowPredicates::isTimeoutFailure,
          () -> increaseTimeoutAndRetry())
    .submit();

// Batch context condition
scheduler.enqueueBatch("Import")
    .forEach(records, r -> importRecord(r))
    .thenWhenBatch(WorkflowPredicates::allSucceeded, () -> markComplete())
    .thenWhenBatch(WorkflowPredicates::needsRollback, () -> rollback())
    .submit();

// Combining conditions
SerializablePredicate<BatchContext> criticalCondition =
    WorkflowPredicates::isCriticalBatch;

scheduler.enqueueBatch("Critical Process")
    .forEach(items, item -> processItem(item))
    .thenWhenBatch(criticalCondition, () -> escalateToOps())
    .submit();
```

## SerializableCheckedConsumer\<T>

Serializable consumer that can throw checked exceptions. Unlike `SerializableConsumer`, this does **not** extend `java.util.function.Consumer` because Consumer does not support checked exceptions.

```java
@FunctionalInterface
public interface SerializableCheckedConsumer<T> extends Serializable {
    void accept(T t) throws Exception;
}
```

**Used in:** `StreamingBatchBuilder.process()` for streaming batch item processing where the action may throw checked exceptions (e.g., `SQLException`, `IOException`).

### Workflow results

`JobBuilder.thenWithResult` takes the preceding step's result. `thenOnSuccessWithResult` takes the root's result. Use `(Report report) -> service.use(report)` or `service::use` because an untyped lambda infers `Object`.

The whole value is copied when the earlier job finishes and stays fixed across retries. Store large values yourself and pass only an ID. If the result is truncated (`ratchet.jobs.max-result-bytes`, default 65,536 bytes) or the bound payload exceeds `ratchet.payload.max-payload-kb` (default 100 KiB), the follow-up goes to the dead letter queue without running and later chain steps are canceled.

### Examples

```java
// Streaming batch with checked exception handling
scheduler.<Long>streamingBatch("Process Users")
    .fromStream(userRepository.streamAllUserIds())
    .process(userId -> {
        // This can throw checked exceptions
        userService.processUser(userId);
    })
    .start();

// Method reference
scheduler.<Long>streamingBatch("Migrate Users")
    .fromStream(userIds.stream())
    .process(migrationService::migrateUser)
    .start();
```

### Comparison with SerializableConsumer

| Feature | SerializableConsumer | SerializableCheckedConsumer |
|---|---|---|
| Extends | `Consumer<T>` + `Serializable` | `Serializable` only |
| Checked exceptions | No | Yes |
| Primary use | Callbacks, progress hooks | Streaming batch processing and workflow results |

## See also

- [JobBuilder Reference](./job-builder)
- [BatchBuilder Reference](./batch-builder)
- [WorkflowCondition Reference](./workflow-condition)

## Batch reduction functions

`SerializableBinaryOperator<R>` extends `BinaryOperator<R>` and `Serializable`. Pass a method
reference or a single-call forwarding lambda to `reducing(identity, combiner)`. The combiner must be
deterministic and free of side effects; Ratchet may fold more than once before one completion wins.
`Long::sum`, `Integer::sum`, `Double::sum`, `Math::max`, and `Math::min` are supported without a
class-policy target entry.

`SerializableFunction<T, R>` supplies collection or streaming child results. Streaming builders also
provide `processChecked(SerializableCheckedFunction<T, R>)` for methods that throw checked exceptions.
`SerializableConsumer<R>` receives the combined value in `thenOnBatchSuccess`. Return the identity
when a child has nothing to report; returning null fails the batch.

`TypeRef<R>` captures a full generic result type, for example `new TypeRef<Set<String>>() {}`. Use
it as the first argument to `reducing` when the combiner method itself is generic. Without a token,
`R` is inferred from the combiner's declared return type, rather than the identity's implementation
class. See [reducing builders](batch-builder.md#reducing-builders) for validation and policy rules.
