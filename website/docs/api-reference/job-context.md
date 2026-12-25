---
sidebar_position: 4
title: JobContext Reference
description: Thread-local access to job execution metadata, parameters, and logging during job execution.
---

# JobContext Reference

Thread-local context object providing job-specific information during execution. `JobContext` gives your job access to its ID, a structured logger, and parameters -- all without explicit parameter passing.

**Package:** `run.ratchet.api`
**Type:** Final class (not instantiable directly)

## Overview

When Ratchet executes your job, a `JobContext` is automatically bound to the executing thread and cleared when the job completes. Access it with `JobContext.current()`:

```java
void processOrder(long orderId) {
    JobContext ctx = JobContext.current();
    ctx.logger().info("Processing order " + orderId);

    String mode = ctx.param("validation-mode", "standard");
    ctx.logger().debug("Validation mode: " + mode);
}
```

`JobContext` is a plain thread-local. Work handed to another thread with `CompletableFuture.supplyAsync(...)` or a separate executor does not inherit it. If a job submits another job and expects caller-principal inheritance, make that submission on the Ratchet execution thread while the context is bound.

## Static methods

### current

```java
public static JobContext current()
```

Retrieves the `JobContext` bound to the current thread.

**Returns:** the `JobContext` for the currently executing job.

**Throws:** `IllegalStateException` if no `JobContext` is bound (i.e., called outside of a Ratchet-managed job execution).

```java
JobContext ctx = JobContext.current();
UUID id = ctx.jobId();
```

### currentOrNull

```java
public static JobContext currentOrNull()
```

Retrieves the `JobContext` bound to the current thread, or returns `null` when called outside a Ratchet-managed job execution.

### bind

```java
public static JobContext bind(UUID jobId, JobLogger logger)
```

Binds a new `JobContext` to the current thread. This is called internally by the Ratchet executor. For unit testing or advanced scenarios, you can call this manually.

**Parameters:**
- `jobId` -- the unique identifier of the job.
- `logger` -- the `JobLogger` instance for this job.

**Returns:** the newly created and bound `JobContext`.

```java
// Unit testing a job that uses JobContext
JobContext ctx = JobContext.bind(UUID.randomUUID(), new TestJobLogger());
try {
    myJob.execute();
} finally {
    JobContext.clear();
}
```

### bind (with parameters)

```java
public static JobContext bind(UUID jobId, JobLogger logger, Map<String, String> params)
```

Binds a new `JobContext` with parameters to the current thread.

**Parameters:**
- `jobId` -- the unique identifier of the job.
- `logger` -- the `JobLogger` instance for this job.
- `params` -- the job parameters map. Wrapped as unmodifiable internally.

**Returns:** the newly created and bound `JobContext`.

```java
// Unit testing with parameters
Map<String, String> params = Map.of("userId", "123", "action", "sync");
JobContext ctx = JobContext.bind(UUID.randomUUID(), new TestJobLogger(), params);
try {
    myJob.execute();
} finally {
    JobContext.clear();
}
```

### bind (with parameters and signal payload)

```java
public static JobContext bind(
    UUID jobId,
    JobLogger logger,
    Map<String, String> params,
    Serializable signalPayload)
```

Binds a context with both job parameters and a pre-deserialized signal payload. Ratchet calls this overload internally when executing a job that was released from `WAITING` status by `deliverSignal()`.

Most application code should not call this directly except in unit tests for signal-aware job methods.

### bind (with caller principal)

```java
public static JobContext bind(
    UUID jobId,
    JobLogger logger,
    Map<String, String> params,
    String callerPrincipal,
    Serializable signalPayload)
```

Binds a context with parameters, the persisted caller principal, and an optional signal payload. Ratchet calls this overload internally while executing persisted jobs. `callerPrincipal` may be `null` when no principal was captured at creation.

### bindAttempt

```java
public static JobContext bindAttempt(
    UUID jobId,
    JobLogger logger,
    Map<String, String> params,
    AttemptToken attemptToken,
    BooleanSupplier currentAttempt)
```

Binds a context that has an [attempt token](#attempt-tokens), for unit tests of job code that calls `attemptToken()` or `isCurrentAttempt()`. The supplier decides what `isCurrentAttempt()` returns, so a test can make the attempt current, then superseded. The token must belong to `jobId`.

```java
UUID jobId = UUID.randomUUID();
AtomicBoolean current = new AtomicBoolean(true);
JobContext.bindAttempt(
    jobId, new NoOpJobLogger(), Map.of(), new AttemptToken(jobId, 3), current::get);
try {
    current.set(false);
    myService.importBatch();  // should stop without writing
} finally {
    JobContext.clear();
}
```

The overload below seeds `lastCheckpoint()` for a retry test. Both `bindAttempt` overloads
use an in-memory holder. It ignores transactions and does not write to a store. It does
apply two rules of a real attempt: one kind of checkpoint per attempt, and one
`runInTransaction` unit at a time. The five-argument overload starts with no checkpoint.

```java
public static JobContext bindAttempt(
    UUID jobId,
    JobLogger logger,
    Map<String, String> params,
    AttemptToken attemptToken,
    BooleanSupplier currentAttempt,
    String initialCheckpoint)
```

Pass `null` for an empty checkpoint. Read `lastCheckpoint()` to inspect values your job
writes. Always call `JobContext.clear()` in a `finally` block.

### clear

```java
public static void clear()
```

Removes the `JobContext` bound to the current thread. Must be called when job execution completes to prevent memory leaks in thread pool environments.

This is called automatically by the Ratchet executor. You only need to call it manually if you use `bind()` directly.

```java
JobContext.bind(UUID.randomUUID(), logger);
try {
    // Job execution
} finally {
    JobContext.clear();
}
```

## Instance methods

### progress

```java
public void progress(long done, long total)
```

Records progress for readers of `JobDetail.progress()`. See [Progress](#progress-1).

### jobId

```java
public UUID jobId()
```

Returns the unique database identifier of the currently executing job. Use this for correlation in logs, monitoring, and when referencing the job in other system components.

**Returns:** the job's unique identifier.

```java
UUID id = JobContext.current().jobId();
log.info("Running job {}", id);
```

### logger

```java
public JobLogger logger()
```

Returns the logger instance for this job. The logger automatically includes job context information (job ID, timestamps) in all log entries.

**Returns:** the job-specific `JobLogger` instance.

The `JobLogger` interface provides five log levels:

```java
JobLogger log = ctx.logger();
log.trace("Fine-grained detail");
log.debug("Diagnostic information");
log.info("Progress milestone");
log.warn("Potential issue");
log.error("Failure occurred");
```

### callerPrincipal

```java
public String callerPrincipal()
```

Returns the principal captured when this job was created, or `null` when no principal was captured. A `null` value means Ratchet did not capture a principal; it is not a synthetic `"system"` value.

### param

```java
public String param(String key)
```

Retrieves a parameter value by key. Parameters are set at submission time via [`JobBuilder.withParam()`](./job-builder#withparam).

**Parameters:**
- `key` -- the parameter key to look up.

**Returns:** the parameter value, or `null` if the key does not exist.

```java
String email = ctx.param("email");
String invoiceId = ctx.param("invoiceId");
```

### param (with default)

```java
public String param(String key, String defaultValue)
```

Retrieves a parameter value with a fallback default. Useful for optional parameters where a sensible default exists.

**Parameters:**
- `key` -- the parameter key to look up.
- `defaultValue` -- the value to return if the key is not found.

**Returns:** the parameter value if present, otherwise the default value.

```java
String batchSize = ctx.param("batchSize", "100");
String timeout = ctx.param("timeout", "30000");
int size = Integer.parseInt(batchSize);
```

### params

```java
public Map<String, String> params()
```

Returns all parameters configured for this job as an unmodifiable map.

**Returns:** unmodifiable `Map<String, String>`, never null.

```java
Map<String, String> allParams = ctx.params();
allParams.forEach((k, v) -> ctx.logger().debug("Param: " + k + "=" + v));
```

### signalPayload

```java
public <T extends Serializable> T signalPayload(Class<T> type)
```

Returns the payload delivered to a signal-waiting job, cast to the requested type. Returns `null` when the current job was not created with [`awaitSignal()`](./job-builder#awaitsignal) or when the delivered signal did not include a payload.

```java
SignalDecision decision = JobContext.current().signalPayload(SignalDecision.class);

if (decision != null && decision.isApproved()) {
    audit.recordApproval(decision.payload(String.class));
}
```

For simple payloads delivered with `deliverSignal(jobId, payload)`, request the payload type directly:

```java
String reviewer = JobContext.current().signalPayload(String.class);
```

### attemptToken

```java
public Optional<AttemptToken> attemptToken()
```

Returns the token of the attempt this context belongs to. It is empty when there is no attempt: in `onSuccess` and `onFailure` callbacks, and in contexts bound with the plain `bind` methods. See [Attempt tokens](#attempt-tokens).

### isCurrentAttempt

```java
public boolean isCurrentAttempt()
```

Returns `true` only while the store shows this job `RUNNING` under this attempt's token. Returns `false` with no database call when there is no attempt, or when Ratchet already knows the attempt has lost its claim: the watchdog took it over, the store rejected one of its writes, or the node is shutting down.

Otherwise each call reads the store. A store error is thrown, never read as current. See [Attempt tokens](#attempt-tokens) for when to call it and what it does not guarantee.

### checkpoint

```java
public void checkpoint(String value)
```

Saves a non-null position for this job. With no transaction, the write finishes before
this method returns. Inside a transaction, Ratchet accepts the value after commit and
saves it in a later flush. A rollback drops the value. See [Checkpoints](#checkpoints).

### lastCheckpoint

```java
public Optional<String> lastCheckpoint()
```

Returns the latest committed value from this attempt, or the value saved by an earlier
attempt. Returns empty if neither exists. It never returns an uncommitted or rolled-back
value. Call it before doing work to check that the store supports checkpoints.

### runInTransaction

```java
public String runInTransaction(TransactionalUnit unit) throws Exception
```

Runs one unit of work in a new transaction on Ratchet's datasource, and saves the unit's
result as the checkpoint in the same transaction. Returns the result once it has committed.
See [Saving the checkpoint with the work](#saving-the-checkpoint-with-the-work).

## Attempt tokens

Every time a node claims a job, the claim gets a sequence number one higher than the job's last claim. An `AttemptToken` holds the job's ID and that sequence. A retry, or a reclaim after a node stops responding, gets a higher sequence. So does a job reset after it failed.

An old attempt can keep running after Ratchet has given its job to a new one: the watchdog's interrupt is cooperative, and a node that was paused for a long time does not know that orphan recovery has moved its jobs. `isCurrentAttempt()` lets such code find out, so it can stop before it does more work.

```java
void importBatch(long batchId) {
    JobContext ctx = JobContext.current();
    for (Chunk chunk : chunks(batchId)) {
        if (!ctx.isCurrentAttempt()) {
            ctx.logger().info("Superseded; leaving the rest to the current attempt");
            return;
        }
        importChunk(chunk);
    }
}
```

### A check is not a fence

`isCurrentAttempt()` can become false just after it returns true. Use it to stop early, not to protect a write. To make sure an old attempt cannot overwrite a newer one, store the token's `sequence()` next to your own data and refuse a write that carries a lower sequence, in the same statement as the write:

```java
AttemptToken token = ctx.attemptToken().orElseThrow();
int updated = jdbc.update(
    "UPDATE import_progress SET last_chunk = ?, attempt_seq = ? "
        + "WHERE batch_id = ? AND attempt_seq <= ?",
    chunkNo, token.sequence(), batchId, token.sequence());
if (updated == 0) {
    return;  // a newer attempt has written here
}
```

Compare tokens only for the same job. `isNewerThan` throws for tokens of different jobs. Each firing of a recurring job, each batch child, chain step and workflow branch is its own job with its own ID, so a token never orders two firings of one schedule. `toString()` gives `jobId:sequence`, and `AttemptToken.parse` reads it back.

### Cost and threads

On SQL stores each `isCurrentAttempt()` call runs a small read in its own transaction. If your job holds a database transaction at the time, the read needs a second connection from the pool, and it waits when the pool is empty. Call it at safe points, outside long transactions, and never in a tight loop. Leave headroom in the pool for these reads.

The token is a value. You can pass it, or the `JobContext` itself, to threads your job starts. `isCurrentAttempt()` works from any thread that holds the context.

## Checkpoints

Use checkpoints to resume a job from a saved position. Execution is at least once:
work since the last durable checkpoint can run again after a crash, timeout or reclaim.
Make that work idempotent. Use the attempt token's sequence as a fence when your data
must reject writes from an older attempt.

Call `checkpoint()` on the thread whose transaction did the work. Within a transaction,
Ratchet accepts the value only after commit. Rollback drops it. The commit callback
records the value in memory and does no store I/O. The background flusher saves the
latest committed value. With no transaction, Ratchet saves it before the call returns.
A transaction around the whole job cannot save intermediate positions before it commits.
Spring drops checkpoints on nested savepoint rollback. Micronaut has no savepoint callback,
so inside a nested savepoint scope Ratchet cannot register the commit callback, and
`checkpoint()` throws `IllegalStateException`.

`ratchet.execution.checkpoint-flush-interval-ms` defaults to `1000` milliseconds.
Before writing the outcome, the worker retries a transient store failure up to twice
for each buffered checkpoint and progress report. An interrupted worker or the watchdog
tries once without waiting. Shutdown tries only the checkpoint.
Canceled and superseded attempts skip the final save. Ratchet ignores writes rejected by
the claim fence and warns about other final save failures without changing the outcome.
A transaction that commits after the interrupt can still lose its checkpoint.
A cooperative stop usually keeps the last committed value. Make repeated work safe in either case.

Values must fit within 1 MiB, including JSON framing. Store keys and positions, rather
than page contents. Ratchet encrypts checkpoints at rest when payload encryption is on.
Checkpoint rows live until the job is archived or deleted.

`checkpoint()` throws `AttemptSupersededException` from `run.ratchet.api.exception` when
Ratchet knows a newer attempt has replaced this one, or when the synchronous store write
rejects its claim. Stop doing work when this happens. Ratchet fences and ignores that
attempt's outcome writes. A successful call inside a transaction does not prove ownership:
the deferred write can still be rejected later.

Both methods throw `UnsupportedOperationException` if the store has no `JobStateStore`
capability. They throw `IllegalStateException` outside an executing persisted attempt.
`checkpoint()` also throws `IllegalStateException` inside a transaction when Ratchet cannot
register the commit callback, for example in a Micronaut nested savepoint scope.
Lifecycle callbacks have no checkpoints. Plain `bind()` contexts have none either.
`checkpoint(null)` throws `NullPointerException`; an oversized value throws
`IllegalArgumentException` before Ratchet registers a commit callback. `checkpoint()` also
throws `IllegalStateException` in an attempt that saves checkpoints with
[`runInTransaction`](#saving-the-checkpoint-with-the-work).

For example, inject a transaction helper and commit each page separately. The helper's
`run` method has `@Transactional`; call it through its injected proxy.

```java
void importPages() {
    JobContext ctx = JobContext.current();
    int next = ctx.lastCheckpoint().map(Integer::parseInt).orElse(0);
    for (int page = next; page < pageCount(); page++) {
        int currentPage = page;
        transactions.run(() -> {
            importPageIdempotently(currentPage);
            ctx.checkpoint(Integer.toString(currentPage + 1));
        });
    }
}
```

In this example the page and its checkpoint commit apart. The checkpoint is saved by a
later flush, so a crash in between runs the page again.

### Saving the checkpoint with the work

`runInTransaction` saves the checkpoint in the same transaction as the work. Ratchet opens
a transaction on the datasource of its own store and runs your unit in it. Then it saves
the unit's result as the checkpoint, and commits. The work and the checkpoint commit
together or roll back together. A retry resumes after the last unit that committed.

```java
void importPages() throws Exception {
    JobContext ctx = JobContext.current();
    while (!ctx.lastCheckpoint().orElse("").equals("done")) {
        ctx.runInTransaction(after -> {
            int page = after == null ? 0 : Integer.parseInt(after);
            importPage(page); // writes through Ratchet's datasource
            return page + 1 < pageCount() ? Integer.toString(page + 1) : "done";
        });
    }
}
```

Ratchet passes the unit the latest committed checkpoint, or null when none is saved. A batch
child with no saved checkpoint gets its partition's checkpoint. The unit returns the next
checkpoint and must not return null. After the last unit, return your own end marker, such
as `"done"` above.

When the unit returns, Ratchet locks the job's queue row and checks that this attempt still
owns the job. The lock lasts until the commit, so a cancel or a reclaim waits for that short
window. It does not wait for the unit's work. If the attempt has lost the job, the unit rolls
back and the call throws `AttemptSupersededException`. Stop work when this happens.

A failure inside the unit rolls it back and reaches your code unchanged. Ratchet does not run
the unit again. Your job can catch the failure, or let it fail the attempt so the retry
policy applies. If a commit fails and Ratchet cannot tell whether it committed, the failure
reaches your code too. Ratchet then reads the stored checkpoint again before the next unit
or `lastCheckpoint()`.

Do not catch a failure from a transactional call inside the unit and carry on. That failure
can mark the transaction rollback-only, and the commit then rolls back without an error.
Ratchet checks that the commit happened. If it did not, the call throws
`IllegalStateException` and nothing is saved, neither the work nor the checkpoint.

If cancellation was requested, the call throws `CancellationRequestedException` before the
unit runs.

The unit locks the rows its work writes, then the job's queue row. Canceling the job locks the
queue row until the canceling transaction ends. An application transaction that writes those
rows and then cancels the job takes the locks in the same order as the unit, so the two do not
deadlock. A transaction that cancels the job first and then writes those rows takes them in the
opposite order. The unit can hold the rows while it waits for the queue row, so the database
rolls one of the two back. To cancel in a transaction that writes those rows, write them first,
or cancel the job in a transaction of its own.

The unit holds one pooled connection from its start to its commit. Keep units short. Ratchet
sets no transaction timeout; the default of the container or transaction manager applies.
`isCurrentAttempt()` inside a unit needs a second connection, so call it between units.
Progress keeps flushing while a unit runs, outside the unit's transaction.

Limits:

- **SQL stores only.** MySQL, PostgreSQL, Oracle and SQL Server support units. On MongoDB the
  call throws `UnsupportedOperationException`, and the unit does not run.
- **Only Ratchet's datasource is inside the transaction.** On Spring, this is the transaction
  manager Ratchet selects for its store. On Micronaut, it is the datasource set by
  `ratchet.jpa.datasource`. Writes through another datasource commit on their own, as do
  nested `REQUIRES_NEW` calls. Under JTA, another XA datasource joins the commit. HTTP calls,
  messages and other external effects need their own idempotency.
- **No open transaction.** Ratchet starts the transaction, so call `runInTransaction` with
  none open. The job method must not be transactional, and it must not have
  `@TransactionalJob`. An EJB method is transactional by default (container-managed
  `REQUIRED`), so mark it `@TransactionAttribute(TransactionAttributeType.NOT_SUPPORTED)`.
  Otherwise the call throws `IllegalStateException`, and the unit does not run. On Spring and
  Micronaut, a transaction on any transaction manager counts.
- **One unit at a time.** A second call while a unit of the same attempt runs throws
  `IllegalStateException`.
- **One kind of checkpoint per attempt.** An attempt uses either `checkpoint()` or
  `runInTransaction`. The first call decides; a call of the other kind then throws
  `IllegalStateException`. A retry is a new attempt and can use either.
- **Isolation.** The unit runs at the default isolation level of the transaction manager.
  Ratchet's checks read current rows, never an earlier snapshot, so they hold at READ
  COMMITTED and at MySQL's REPEATABLE READ. At a stricter level on PostgreSQL, Oracle or SQL
  Server, a cancel or reclaim during the unit can make Ratchet's checkpoint write fail with a
  serialization error instead of `AttemptSupersededException`. The unit rolls back either way.

Results follow the 1 MiB checkpoint limit. A larger result throws `IllegalArgumentException`,
and the unit rolls back.

## Progress

Call `ctx.progress(done, total)` as work advances. It records the latest value in
memory, so it is cheap to call in a loop. Both values must be non-negative. Totals
are estimates: `done` may exceed `total`. Readers should clamp values for display.

Progress is observational and not transactional. A rollback does not undo a report.
Ratchet writes at most once per configured interval, plus once before the job finishes
or retries. Persistence is best effort. Cancellation or a crash can lose the last value.
An idle node or a job that never reports makes no progress writes.

Valid reports are silent no-ops in plain `bind()` contexts, lifecycle callbacks,
`bindAttempt()` test contexts, stores without `JobStateStore`, and superseded attempts.
Negative values still throw `IllegalArgumentException` in these contexts.

Read `JobQueryService.getJobDetail(id).orElseThrow().progress()`. The nullable
`JobProgress` record contains `done`, `total`, and `reportedAt`, the report time.
Progress remains after completion and is not reset on retry. If `reportedAt` is
before `JobDetail.executionStartTime()`, the value came from an earlier execution. A continued job keeps the previous run's progress until it reports again.
The default flush interval is 10000 ms. Set
`ratchet.execution.progress-flush-interval-ms` to change it.

## Thread-local lifecycle

`JobContext` uses `ThreadLocal` storage. The lifecycle is:

1. **Bind** -- Ratchet creates and binds a `JobContext` when job execution begins.
2. **Available** -- `JobContext.current()` returns the context throughout job execution.
3. **Clear** -- Ratchet removes the context when the job completes (success or failure).

Each thread has its own isolated context, preventing cross-contamination when multiple jobs run concurrently.

:::warning
`JobContext.current()` only works inside a Ratchet-managed job execution. Calling it from other threads, background tasks, or outside a job throws `IllegalStateException`.
:::

## Example: multi-step job with parameters

```java
@ApplicationScoped
public class OrderProcessor {

    @Inject OrderRepository orders;
    @Inject InventoryService inventory;
    @Inject NotificationService notifications;

    public void processOrder(long orderId) {
        JobContext ctx = JobContext.current();
        ctx.logger().info("Processing order " + orderId);

        // Read configuration from parameters
        String mode = ctx.param("fulfillment-mode", "standard");
        boolean priority = "express".equals(mode);

        // Step 1: Validate
        ctx.logger().debug("Validating order");
        orders.validate(orderId);

        // Step 2: Reserve inventory
        ctx.logger().debug("Reserving inventory");
        inventory.reserve(orderId, priority);

        // Step 3: Confirm
        ctx.logger().info("Order " + orderId + " confirmed");
        notifications.orderConfirmed(orderId);
    }
}
```

Submit the job with parameters:

```java
scheduler.enqueue(() -> orderProcessor.processOrder(orderId))
    .withParam("fulfillment-mode", "express")
    .withTags("orders", "fulfillment")
    .submit();
```

## Example: unit testing with JobContext

```java
@Test
void testJobUsesParameters() {
    // Arrange
    Map<String, String> params = Map.of("mode", "strict");
    JobContext.bind(UUID.randomUUID(), new NoOpJobLogger(), params);
    try {
        // Act
        myService.processWithContext();

        // Assert
        // verify behavior when mode=strict
    } finally {
        JobContext.clear();
    }
}
```

## See also

- [JobBuilder Parameters](./job-builder#withparam)
- [Signal-Waiting Jobs](./job-builder#awaitsignal)
- [JobLogger SPI](./spi-interfaces#joblogger)
- [JobSchedulerService Reference](./job-scheduler-service)

## Continuation

Use `requestContinuation()` to split checkpointed work into executions without spending
retry attempts. Pass a non-negative `Duration` to delay the next execution; the last call
wins. The request stays in memory and only takes effect if the method returns normally.
Ratchet clears the request before each call it makes, including resilience-strategy re-runs.
An interceptor that re-calls the method inside one call does not clear the request, so call
`requestContinuation()` only right before returning.
For example, a cursor-based job can yield at a safe point:

```java
String cursor = ctx.lastCheckpoint().orElse(START);
while (cursor != null) {
  cursor = processPage(cursor);         // own transaction
  ctx.checkpoint(cursor);
  if (ctx.isCancellationRequested()) { ctx.requestContinuation(); return; }
}
```

Return only after the work's transaction commits. Rollback, including rollback-only,
drops its checkpoint and the next execution repeats the work. Use idempotent page processing.
The next execution becomes eligible after the delay and is picked up at the next poll.
The continuation transition gives the claim back only if no timeout charge has been committed
under the same claim. If the watchdog commits its charge first, the continuation transition
misses, the run's result is discarded, and normal timeout handling uses a retry attempt.

Continued runs ignore return values and skip `onSuccess`, result persistence and success
finalization. Attempts and the circuit breaker are untouched. Execution history records
`SUCCEEDED` only after the continuation transition succeeds; runs may share an attempt number.
The store transition uses the `release_claim` metric. Previous progress remains visible until the next report.

Continuation requires `JobStateStore`, like checkpoints. Outside a persisted attempt it
throws `IllegalStateException`; without job state it throws `UnsupportedOperationException`.
Null delay throws `NullPointerException`; negative delay throws `IllegalArgumentException`.

`ratchet.execution.max-continuations` defaults to 1000 and counts the life of the job across
retries. At the limit the job fails without another retry attempt, then Ratchet makes a
best-effort reset so manual retry gets a fresh budget. The count is an upper bound:
a crash, lost race or failed transition can spend a continuation that never runs. A crash
before reset can leave the old count, so manual retry may fail early. Transient store failures
of the counter increment and the claim release are retried without spending an attempt. Both
use the same test: a failure is transient when the store reports it as transient, or when its
cause is a SQL connection failure or a rolled-back transaction such as a deadlock. The counter
records the claim that wrote it, so retrying a write whose result was lost does not count twice.
