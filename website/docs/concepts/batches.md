---
sidebar_position: 8
title: Batches
description: BatchBuilder for in-memory collections and StreamingBatchBuilder for large datasets
---

# Batches

Ratchet provides two batch processing APIs: `BatchBuilder` for in-memory collections and `StreamingBatchBuilder` for large datasets that shouldn't be loaded entirely into memory.

## Retrying failed children

You can retry a failed child while its batch is still running. The retry updates the batch's
failure counter so later completion counts the child once. Parents and children of a
finished batch cannot be retried. `retryJob` returns `false` for them. `retryJobs` skips them.
Cancelling a child counts as a failure. The batch completes as soon as its last child ends.

## How Batches Work

A batch consists of a **parent job** (BATCH_PARENT) and many **child jobs** (BATCH_CHILD). The parent tracks overall progress but performs no work itself. Each child executes independently and in parallel, following the normal job lifecycle. Retries are configured for all children on the builder; the default remains no retries.

<div class="docs-diagram" role="img" aria-label="Batch execution flow: submit creates a parent job, the parent creates child jobs, children execute independently, then parent evaluates success or failure callbacks.">
  <div class="docs-diagram-flow">
    <div class="docs-diagram-card docs-diagram-card--primary">
      <strong>`BatchBuilder.submit()`</strong>
      <small>Persists the batch parent and child job definitions.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--muted">
      <strong>BATCH_PARENT</strong>
      <small>Tracks progress and owns callbacks, but performs no user work.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--active">
      <strong>N child jobs</strong>
      <small>Each child has independent failure handling and the retry settings from the builder.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--store">
      <strong>Progress aggregation</strong>
      <small>Child completions update batch metrics and parent progress.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--success">
      <strong>Batch callbacks</strong>
      <small>`onBatchSuccess` runs if all pass; `onBatchFailure` runs if any fail.</small>
    </div>
  </div>
</div>

An empty collection or stream completes as succeeded during submission. Its workflow branches are routed as for a batch with a 100% success rate and zero failures. Routing is exclusive, so the first matching branch runs and every other branch is canceled.

## Deduplicating Batch Submissions

Use a stable key when retrying a batch submission:

```java
JobHandle handle = scheduler.enqueueBatch("Import Users")
    .withIdempotencyKey("users-import-2026-11-03")
    .forEach(users, user -> userService.importUser(user))
    .submit();
```

The key belongs to the batch parent. A later submission with the same key returns the original handle. It writes no parent, children, progress hook or branches, even after job history is purged. Children and branch jobs keep generated keys. Single jobs and batches share the key namespace.

Keys are trimmed. After trimming, a key longer than 36 characters, or one with a character outside printable ASCII (`U+0020` through `U+007E`), throws `IllegalArgumentException` from `withIdempotencyKey`. Null, or a key that is empty after trimming, keeps the generated key.

Streaming batches support the same method before `start()`. If the key already belongs to a job when `start()` checks it, `start()` returns the original handle and closes the stream without reading it. A submission that loses a race on the key may already have read items (see below). `start()` closes the stream whether it returns or throws. Both invocation builders support it too.

If two batch submissions of any kind, including partitioned batches, race on the same key, the loser waits until the winner's transaction ends, then returns the original handle if it commits. If it rolls back, submission can proceed. The caller's transaction stays usable. If the winner commits but the original job cannot be looked up, the loser throws `DuplicateIdempotencyKeyException` instead, and the caller's transaction still stays usable. A streaming loser closes the stream. Unlike a duplicate that `start()` finds before it reads the stream, a streaming loser may already have read items, because payloads are validated before the parent is created. If a streaming loser would throw `DuplicateIdempotencyKeyException` and closing the stream fails, `start()` throws `IllegalStateException` instead, with the duplicate as its cause and the close failure suppressed on it, and the transaction rolls back. On MySQL the wait is bounded by `innodb_lock_wait_timeout`. If the wait times out, submission throws `RatchetTransientStoreException` and marks the caller's transaction rollback-only. Roll it back and retry in a new transaction. With the MongoDB store, the winner's parent write commits in its own transaction, so rolling back the winner's caller transaction does not release the key, and the loser returns the original handle. Execution remains at least once.

With the MongoDB store, the writes of a submission do not join the caller's transaction, so rolling that transaction back does not undo them. What a failed submission leaves depends on the builder:

- `BatchBuilder.submit()` stores the whole batch in one MongoDB transaction. If it throws because a write failed, nothing is stored and the key stays free, so a retry with the same key creates the batch. If MongoDB stored the batch but its reply was lost, `submit()` can throw although the batch exists. A retry with the same key then returns the handle of that batch and does not create a second one.
- A partitioned batch (`forEachPartition`) first stores its generation and then its items. If it fails in between, recovery cancels the generation after `ratchet.batch.partition-grace`. See [Partitioned batches](#partitioned-batches).
- A streaming `start()` stores the items in chunks. If it throws after the batch was created, the batch and its key stay. A retry with the same key then returns that batch's handle and writes nothing. The batch is normally canceled (see [If the submission fails](#if-the-submission-fails)), so use a new key to submit the items again.

A single job keeps its key when its tags, chain steps or branches fail to save.

## BatchBuilder -- In-Memory Collections

Use `BatchBuilder` when the entire collection fits in memory:

```java
List<User> users = userRepository.findAllPending();

scheduler.enqueueBatch("Import Users")
    .forEach(users, user -> userService.importUser(user))
    .withMaxRetries(3)
    .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(2))
    .submit();
```

### Child Retries

Retries are opt-in and apply to every child in the batch. `withMaxRetries(3)` allows three attempts after the initial failure. `withTimeout(duration)` sets an execution timeout for every child in the same way; without it, children use the global default SLA. The parent and batch-level workflow branches do not inherit these settings.

Builder order does not change the result. You can set the retry options before or after `forEach`; they apply to the whole batch.

### Progress Monitoring

Track batch progress with a callback:

```java
scheduler.enqueueBatch("Process Orders")
    .forEach(orders, order -> orderService.process(order))
    .onProgress(ctx -> {
        log.info("Batch {} is {}% complete ({}/{} items, {} failures)",
            ctx.batchId(),
            ctx.percentDone(),
            ctx.completedItems(),
            ctx.totalItems(),
            ctx.failedItems());
    })
    .submit();
```

The `BatchContext` record provides:

| Method | Description |
|--------|-------------|
| `batchId()` | Unique identifier of the batch |
| `totalItems()` | Total number of child jobs |
| `completedItems()` | Successfully completed children |
| `failedItems()` | Failed children |
| `percentDone()` | Completion percentage (0-100) |
| `isComplete()` | Whether all items have been processed |
| `successRate()` | Ratio of successes to total processed (0.0-1.0) |

### Batch Completion Handlers

React to the batch finishing:

```java
scheduler.enqueueBatch("Nightly Sync")
    .forEach(accounts, account -> syncService.sync(account))
    .thenOnBatchSuccess(() -> notifyService.sendSyncComplete())
    .thenOnBatchFailure(() -> alertService.sendSyncFailed())
    .submit();
```

### Conditional Workflows on Batches

Use batch-level conditions for more nuanced reactions:

```java
public final class MigrationBatchConditions {
    public static boolean needsPartialRecovery(BatchContext ctx) {
        return ctx.failedItems() > 0 && ctx.successRate() > 0.8;
    }

    public static boolean isLargeBatch(BatchContext ctx) {
        return ctx.completedItems() > 1_000;
    }
}

scheduler.enqueueBatch("Data Migration")
    .forEach(records, record -> migrationService.migrate(record))

    // Fire when success rate is above 95%
    .thenWhenSuccessRate(0.95, () -> reportService.generateSuccessReport())

    // Fire when more than 10 items fail
    .thenWhenFailureCount(10, () -> alertService.escalateToOps())

    // Custom condition based on BatchContext
    .thenWhenBatch(
        MigrationBatchConditions::needsPartialRecovery,
        () -> partialRecoveryService.run())

    // Full workflow branch with description
    .thenBranch(
        WorkflowCondition.batchCustom(MigrationBatchConditions::isLargeBatch),
        () -> analyticsService.recordLargeBatch(),
        "Track large batch completions")

    .submit();
```

### Batch API Summary

| Method | Description |
|--------|-------------|
| `forEach(items, action)` | Process each item in the collection |
| `withIdempotencyKey(key)` | Deduplicate submissions using the batch parent key |
| `withMaxRetries(retries)` | Set child retry attempts (default: 0) |
| `withBackoff(policy, delay)` | Set the child retry backoff policy |
| `withTimeout(duration)` | Set the child execution timeout (default: global default SLA) |
| `withResource(name)` | Share named resource permits across all children and other jobs using that name |
| `onProgress(hook)` | Track progress during execution |
| `thenOnBatchSuccess(task)` | Execute on 100% success |
| `thenOnBatchFailure(task)` | Execute on any failure |
| `thenWhenSuccessRate(rate, task)` | Execute when success rate meets threshold |
| `thenWhenFailureCount(max, task)` | Execute when failure count reaches threshold |
| `thenWhenBatch(predicate, task)` | Execute when custom BatchContext condition is met |
| `thenBranch(condition, task, desc)` | Full workflow branch with WorkflowCondition |
| `submit()` | Submit the batch for execution |

## StreamingBatchBuilder -- Large Datasets

When your dataset is too large to load into memory, use `StreamingBatchBuilder`. It consumes a `Stream<T>` in chunks, creating child jobs as it goes:

```java
scheduler.<User>streamingBatch("Process All Users")
    .fromStream(userRepository.streamAll())
    .process(user -> userService.processUser(user))
    .withChunkSize(500)
    .withMaxRetries(3)
    .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(2))
    .start();
```

### How Streaming Works

1. The stream is consumed in chunks of `chunkSize` items (default: 100)
2. Each chunk creates a batch of child jobs via a bulk insert
3. The parent BATCH_PARENT job is created to track overall progress
4. Streaming continues until the stream is exhausted
5. The submission stores the exact number of items once the stream ends. Until then the batch is *open* and cannot complete, whatever its children have done.

With the SQL stores, the whole submission is one transaction, so no child runs before `start()` returns and the transaction commits. With the MongoDB store, child jobs run as soon as their chunk is written, while the stream is still being read.

This means a million-row result set is never held in memory; it's processed in 100-item chunks.

### Streaming Progress

`StreamingBatchContext` tracks progress during the stream consumption phase (not during job execution):

```java
scheduler.<Transaction>streamingBatch("Reconcile Transactions")
    .fromStream(transactionDao.streamUnreconciled())
    .process(tx -> reconciliationService.reconcile(tx))
    .withChunkSize(1000)
    .onProgress(ctx -> {
        log.info("Streamed {} items in {} chunks",
            ctx.processedItems(), ctx.chunksInserted());
    })
    .onBatchProgress(ctx -> {
        log.info("Batch {} is {}% complete",
            ctx.batchId(), ctx.percentDone());
    })
    .start();
```

| Context | Phase | Total Known? |
|---------|-------|-------------|
| `StreamingBatchContext` | Stream consumption (job creation) | No |
| `BatchContext` | Job execution | Once the stream has been read |

With the MongoDB store, `onBatchProgress` can run while the stream is still being read. The size of the batch is not known then: `isTotalKnown()` returns `false`, `totalItems()` returns `BatchContext.UNKNOWN_TOTAL`, `isComplete()` returns `false` and `percentDone()` returns 0.

### If the Submission Fails {#if-the-submission-fails}

`start()` throws if the stream, a chunk or the stream's `close()` fails. You get the original exception, with one difference: if the stream itself submits a job and that fails because of a duplicate key or a resource with no limit, `start()` throws `IllegalStateException` with the original as its cause.

- With the SQL stores, the transaction rolls back and nothing is left behind.
- With the MongoDB store, Ratchet cancels the batch, its waiting items and its callbacks. Items that had already run are not undone. If the batch was fully written and every item had already finished, for example because only `close()` failed, Ratchet keeps the finished batch, runs its callbacks and logs a warning. `start()` still throws.

If you cancel the batch while its stream is still being read, `start()` stops reading, cancels any items written during the cancel and returns the handle of the canceled batch.

### If the Submitting Node Dies (MongoDB) {#if-the-submitting-node-dies}

The node that streams a batch holds a lease on it for 5 minutes and keeps renewing it while it reads the stream. If the node dies, the lease runs out. The next batch recovery scan on any node then cancels the batch, its waiting items and its callbacks. With the default scan interval of 15 minutes, this takes up to about 20 minutes. Until then, the items already written keep running.

The batch ends as `CANCELED`. Items that already ran are not undone. `thenOnBatchFailure` and the other callbacks do not run, the same as after a failed `start()`. Ratchet logs one warning with the batch id and the number of completed and failed items. To process the rest, submit a new batch, with a new idempotency key if you used one.

A node that is still alive can also lose its lease. If it cannot renew the lease for 5 minutes, for example because of a long pause of the process or a store outage, another node may cancel the batch. `start()` then throws an `IllegalStateException`.

If the node dies before the batch is stored, nothing is left and the key stays free.

Versions before 0.7.0 could leave a batch that never ends and that no scan finds: a batch job that stays `PENDING` without a batch record, or a `BatchBuilder` batch without its items. Version 0.7.0 does not clean these up. Cancel such a batch with `cancelJob`. It keeps its idempotency key, so use a new key to submit the items again.

The SQL stores do not need a lease, because the database rolls the submission back if the node dies.

### Streaming Completion Handlers

The same batch-level handlers work with streaming batches:

```java
scheduler.<Record>streamingBatch("ETL Pipeline")
    .fromStream(sourceDb.streamRecords())
    .process(record -> etlService.transform(record))
    .withChunkSize(200)
    .thenOnBatchSuccess(() -> etlService.markComplete())
    .thenOnBatchFailure(() -> etlService.rollback())
    .thenWhenSuccessRate(0.99, () -> qualityService.certify())
    .start();
```

### Streaming API Summary

| Method | Description |
|--------|-------------|
| `fromStream(stream)` | Set the input stream |
| `process(action)` | Define per-item processing logic |
| `withChunkSize(size)` | Items per bulk insert (default: 100) |
| `withIdempotencyKey(key)` | Deduplicate submissions using the batch parent key |
| `withMaxRetries(retries)` | Set child retry attempts (default: 0) |
| `withBackoff(policy, delay)` | Set the child retry backoff policy |
| `withTimeout(duration)` | Set the child execution timeout (default: global default SLA) |
| `withResource(name)` | Share named resource permits across all children and other jobs using that name |
| `onProgress(hook)` | Track streaming progress |
| `onBatchProgress(hook)` | Track batch execution progress |
| `thenOnBatchSuccess(task)` | Execute on 100% success |
| `thenOnBatchFailure(task)` | Execute on any failure |
| `thenWhenSuccessRate(rate, task)` | Execute when success rate meets threshold |
| `thenWhenFailureCount(max, task)` | Execute when failure count reaches threshold |
| `thenWhenBatch(predicate, task)` | Execute when custom condition is met |
| `start()` | Begin streaming and job creation |

## Batch vs Streaming: When to Use Which

| Factor | BatchBuilder | StreamingBatchBuilder |
|--------|-------------|----------------------|
| Dataset size | Fits in memory | Any size |
| Input type | `Collection<T>` | `Stream<T>` |
| Total known upfront | Yes | No (stream not exhausted) |
| Memory usage | Proportional to collection size | Constant (chunk size) |
| Child creation | All at once | In chunks |
| Submit method | `submit()` | `start()` |

**Rule of thumb:** If you can call `findAll()` without worrying about memory, use `BatchBuilder`. If you need `streamAll()` or are reading from a file/external source, use `StreamingBatchBuilder`.

## Control a running batch

Pass the batch parent id to the existing scheduler methods:

```java
scheduler.cancelJob(batch.id());
scheduler.pauseJob(batch.id());
scheduler.resumeJob(batch.id());
scheduler.retryJob(batch.id());
```

`cancelJob` cancels PENDING, PAUSED and WAITING children and unstarted callbacks,
including the chain steps below those callbacks. A RUNNING child finishes its current
attempt. If that attempt fails, it is not retried. No child starts a new attempt after
the cancel. No batch callback runs after cancellation.

`pauseJob` pauses PENDING children. RUNNING children finish and count toward the batch.
Callbacks stay locked, and the parent cannot complete while paused. This pauses the
children that are pending at that moment. A child retried during the pause, whether
automatically or by `retryJob`, comes back PAUSED and runs when the batch resumes.

`resumeJob` restores all PAUSED children to their previous status. This includes
children paused one by one before the batch pause. It also checks whether the batch
finished while paused, so completion and callbacks can proceed immediately.

`retryJob` on an open parent retries all FAILED children. It returns `true` if at
least one child was reset. The parent must be PENDING or PAUSED and completion must
not have been processed. Finished batches cannot be reopened. Retried children of
a paused batch come back PAUSED and run when the batch resumes.

Use `retryJobs` to select children by additional filters. Each call resets at most
1000 children:

```java
scheduler.retryJobs(
    JobFilter.builder().parentJobId(batch.id()).types(JobType.BATCH).build(), 1000);
```

On MongoDB, streaming submission and batch control update children in separate transactions,
one per chunk. Children submitted after a control operation has passed their chunk may
be missed. If a batch pause or resume is interrupted, call it again to finish the
remaining children. Recovery finishes an interrupted cancellation of an open batch with
a CANCELED parent.

On MySQL, batch pause, resume and cancel throw `RatchetTransientStoreException` when they
run in a transaction whose snapshot was taken before the batch was submitted. Retry the
operation in a new transaction.

## Batch Recovery

Two timers keep batches moving after a crash. The general crash-recovery scan resets orphaned batch children: any child stuck in RUNNING on a node whose heartbeat has gone stale is reset to PENDING and re-executed.

The `BatchRecoveryTimer` handles a different failure mode. A batch can finish all of its children, yet the parent's completion flag is never set because the marking transaction was lost to a crash, network partition, or rollback. The timer scans every 15 minutes for these stuck-but-complete batches, sets the completion flag, and fires the parent's completion handlers and any conditional branches. Each scan goes through all of these batches. If it cannot finish one, for example because the record cannot be decrypted, it logs a warning with the batch id, goes on with the next one, and tries again on the next scan.

The timer also completes a batch that an old node left open because it does not have the class of a workflow condition. See [Jobs and batches with workflow conditions](../deployment/rolling-upgrades.md#jobs-and-batches-with-workflow-conditions).

The parent job tracks progress based on child status counts, so when orphaned children are recovered and re-executed, progress catches up, and the recovery timer closes out batches whose completion was never recorded. With the MongoDB store, the timer also [cancels a streaming batch whose submitting node died](#if-the-submitting-node-dies). It leaves a batch alone while its submission is still adding items.

## Related

- [Job Types](./job-types.md) -- BATCH_PARENT and BATCH_CHILD execution types
- [Workflows](./workflows.md) -- Workflow conditions including batch-specific conditions
- [Error Handling](./error-handling.md) -- How individual child failures are handled

## Folding partial results

A reducing batch persists each child's return value and folds those partials after every child
succeeds. Its success callback receives the combined value:

```java
scheduler.enqueueBatch("scan")
    .reducing(0L, Long::sum)
    .forEach(ranges, r -> scans.count(r))
    .thenOnBatchSuccess(total -> audit.record(total))
    .submit();
```

Call `reducing` before adding items, processing, or a success callback. An empty batch delivers the
identity without calling the combiner. A child with nothing to report must return the identity.
Null or truncated partials, deserialization errors, combiner exceptions, and an oversized combined
result fail the batch and select its failure callback. A failed child prevents folding entirely.
After a fold failure, rate, failure-count, and custom batch conditions do not fire.

The combiner must be deterministic and free of side effects. Recovery and competing nodes may run
it more than once; only one completion commits. Partial results remain protected from retention
archiving until batch completion. The fold runs on the job executor without holding a transaction
while calling user code. `ratchet.batch.fold-timeout` (ISO-8601 duration, default `PT5M`) controls when
recovery may retake an abandoned fold claim. This is a claim timeout, not an interruption deadline.
The combined value uses `ratchet.jobs.max-result-bytes`.

`R` comes from the combiner method's declared generic return type, with primitives boxed. Both
combiner parameters must also be `R`. Child results must match `R` (subclasses are accepted when `R`
is a plain class), and the success callback parameter must match exactly. Generic results such as
`Map<String, Long>` are supported; arrays, wildcards, and unresolved type variables are rejected.
For a generic combiner method, specify the full type explicitly:

```java
scheduler.enqueueBatch("tags")
    .reducing(new TypeRef<Set<String>>() {}, Set.of(), Sets::union)
    .forEach(items, item -> tags.read(item))
    .thenOnBatchSuccess(all -> audit.recordTags(all))
    .submit();
```

Result classes must pass both invocation and result-type class policies, recursively. The JDK
value types `Long`, `Integer`, `Double`, `Boolean`, `String`, `BigDecimal`, and `BigInteger`, and
container raw types `Map`, `List`, and `Set`, are exempt; container arguments are still checked.
`Long::sum`, `Integer::sum`, `Double::sum`, and static `Math::min` / `Math::max` need no target
allowlist entry. Identity serialization and restoration as `R` are validated at submission.


## Partitioned batches

A partition set is a durable job identified by a caller partition key. Its ranges keep their
original list indexes. A generation is an ordinary batch that runs selected partitions.

```java
scheduler.enqueueBatch("Import accounts")
    .forEachPartition("accounts-import", KeyRange.split(0, 10000, 1000), jobs::importRange)
    .withMaxRetries(0)
    .submit();

// In the job bean:
public void importRange(KeyRange range) {
    long next = JobContext.current().lastCheckpoint()
        .map(Long::parseLong).orElse(range.from());
    for (long id = next; id < range.to(); id++) {
        importAccount(id);
        JobContext.current().checkpoint(Long.toString(id + 1));
    }
}
```

After trimming, partition keys must contain 1 to 36 printable ASCII characters (`U+0020` through
`U+007E`). All stores compare these keys with case-sensitive matching.

Resubmit with the same partition key and identical ranges to run only unfinished partitions.
Each resumes from its saved checkpoint. A running generation returns its existing batch handle.
A later generation can use a different action, options, arguments or callbacks.

Use `reopen(List.of(0))` to run selected partitions from the start. Reopening requires
`withIdempotencyKey("unique-request-key")`. Retrying that request with the same idempotency key
returns its existing handle and does not reopen twice.

`query.getPartitionSet(key)` reports the latest generation and whether it is open.
`query.getBatchPartitions(key, limit, offset)` pages the partitions. Pause, cancel or retry a
partition through the existing job operations on `BatchPartition.childJobId()`.
`scheduler.deletePartitionSet(key)` deletes a sealed set. The key can then start a new set.
The latest batch id may refer to an archived job, including during authorization checks.

Partition actions must be idempotent. A crash or a canceled running child can redo work after the
last flushed checkpoint. A checkpoint can lag the last unflushed write. Callbacks and progress
cover one generation. The batch recovery timer seals completed generations, by default every
15 minutes. The next submit also seals lazily. A paused parent keeps its generation open and
protected from archiving. Reducing and streaming batches cannot be partitioned.

The key must be nonblank and at most 36 characters after trimming. Ranges must be nonempty,
nonoverlapping and identical on resubmission. A set has at most `ratchet.batch.max-partitions`
ranges (default 10000). Incomplete submissions with missing children are canceled after
`ratchet.batch.partition-grace` (default `PT30M`).
