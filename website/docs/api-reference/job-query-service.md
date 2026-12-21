---
sidebar_position: 3
title: JobQueryService Reference
description: Read-only query API for dashboards, admin tools, job detail pages, history, and queue health.
---

# JobQueryService

`JobQueryService` is the read-only companion to [`JobSchedulerService`](./job-scheduler-service). Inject it in dashboards, CLIs, support tools, and health checks that need to inspect jobs without scheduling or mutating them.

```java
@Inject
JobQueryService jobs;
```

**Package:** `run.ratchet.api`
**Type:** Interface
**Stability:** `@Incubating`

## When to use it

Use `JobQueryService` when you need:

- A pageable job list for an admin screen
- A detail view for a single job, including parameters and execution history
- Batch child listings
- Active recurring master listings
- A point-in-time queue health snapshot

For lifecycle operations such as cancel, pause, resume, retry, and signal delivery, use [`JobSchedulerService`](./job-scheduler-service).

## Methods

### findJobs

```java
JobPage<JobSummary> findJobs(JobFilter filter, int limit, int offset)
```

A business-key filter searches job rows, including finished jobs. It sees recurring masters only when `types` is exactly `RECURRING`, which reads the recurring store. Other searches need the query capability and find nothing without it. To ask whether a key is held now, use [`BusinessKeyLookup.findBusinessKeyHolder`](./job-scheduler-service#business-key-lookup).

Returns a page of lightweight job summaries matching the supplied filter.

```java
JobFilter filter = JobFilter.builder()
    .statuses(JobStatus.PENDING, JobStatus.RUNNING, JobStatus.FAILED)
    .types(JobType.SINGLE, JobType.CHAIN)
    .tags("billing")
    .createdAfter(Instant.now().minus(7, ChronoUnit.DAYS))
    .sortField(JobQuerySortField.CREATED_AT)
    .sortAscending(false)
    .build();

JobPage<JobSummary> page = jobs.findJobs(filter, 50, 0);

for (JobSummary job : page.items()) {
    log.info("{} {} {}", job.id(), job.status(), job.methodName());
}
```

`JobFilter` fields are optional. A `null` field means "do not constrain this dimension." Vararg filters such as `statuses()` and `types()` ignore empty argument lists, so a UI can safely pass zero selected statuses to mean "all statuses."

For nonblank filter values, the service uses the same spelling as submission. It applies `String.trim()` to `businessKey`, `idempotencyKey`, and `resourceName`, and `String.strip()` to the node id in `pickedBy`. These values preserve case. Tags are trimmed and lowercased with `Locale.ROOT`.

With `includeArchived(true)`, sorting and cursor pagination use the same effective values across retained jobs and archives. In SQL stores, terminal jobs no longer retain their live queue row: their `scheduledTime` falls back to execution start time, then creation time. Archival records that effective value as `originalScheduledTime`; it cannot reconstruct a scheduled time already removed with the queue row.
For archived and purged keys, use [`IdempotencyKeyLookup.findIdempotencyKeyHolder`](./job-scheduler-service#idempotency-key-lookup); `JobFilter.idempotencyKey` searches live jobs only.

Archive inclusion is skipped whenever `callerPrincipal`, `tags`, `propertyFilters`, `idempotencyKey`, `pickedBy`, `resourceName`, or `traceCorrelationId` constrains the query, because archived rows do not retain these fields and cannot satisfy those filters or authorization scopes.

Jobs can be filtered by indexed extension properties when the store advertises `JobPropertyStore`. Non-empty property filters throw `UnsupportedOperationException` when that capability is absent:

```java
JobFilter filter = JobFilter.builder()
    .propertyEquals("ratchet-blocks.block_name", "invoice.send")
    .propertyIn("ratchet-blocks.block_version", Set.of("1", "2"))
    .build();
```

`propertyEquals(key, value)` requires an exact key/value match; `propertyIn(key, values)` requires the key to hold one of the given values. Constraints on different keys combine with AND; a repeated call for the same key replaces the earlier constraint.

### getJobDetail

```java
Optional<JobDetail> getJobDetail(UUID jobId)
```

Returns the full read-only job view, including the summary, job parameters, trace context, result metadata, timing, execution history, and direct dependant job IDs.

```java
JobDetail detail = jobs.getJobDetail(jobId)
    .orElseThrow(() -> new NotFoundException("job not found"));

JobSummary summary = detail.summary();
Map<String, String> params = detail.params();
List<ExecutionHistorySummary> history = detail.executionHistory();
```

The result is empty when the job does not exist or the caller is not allowed to read it.

### getExecutionHistory

```java
List<ExecutionHistorySummary> getExecutionHistory(UUID jobId)
JobPage<ExecutionHistorySummary> getExecutionHistory(UUID jobId, int limit, int offset)
```

Returns execution attempts for a job ordered by attempt number. The list-returning convenience
method returns the first default page.

```java
JobPage<ExecutionHistorySummary> attempts = jobs.getExecutionHistory(jobId, 100, 0);
long failures = attempts.items().stream()
    .filter(attempt -> !attempt.succeeded())
    .count();
```

### getQueueHealth

```java
QueueHealthSnapshot getQueueHealth()
```

Returns best-effort aggregate counts from the backing store.

```java
QueueHealthSnapshot health = jobs.getQueueHealth();
log.info("pending={} running={} failed={}",
    health.pendingCount(),
    health.runningCount(),
    health.failedCount());
```

`pendingCount()` counts every job in `PENDING` status. That includes scheduled jobs that are not due yet and the pending parent jobs of open batches, which no worker runs. `readyCount()` counts only jobs that are due and wait for a worker. `oldestPendingJobTime()` is the earliest scheduled time among them, or `null` if no job waits.

This snapshot is intentionally not transactionally consistent across every field. Treat it as dashboard telemetry, not as a decision-making lock.

### getDependants

```java
List<JobSummary> getDependants(UUID jobId)
JobPage<JobSummary> getDependants(UUID jobId, int limit, int offset)
```

Returns direct dependant jobs whose `dependsOn` field points at the supplied parent job. The
list-returning convenience method returns the first default page.

### getBatchChildren

```java
JobPage<JobSummary> getBatchChildren(UUID batchParentId)
JobPage<JobSummary> getBatchChildren(UUID batchParentId, int limit, int offset)
```

Returns child jobs for a batch parent.

```java
JobPage<JobSummary> children = jobs.getBatchChildren(batchId, 100, 0);
int completed = (int) children.items().stream()
    .filter(child -> child.status() == JobStatus.SUCCEEDED)
    .count();
```

### getRecurringMasters

```java
JobPage<JobSummary> getRecurringMasters()
JobPage<JobSummary> getRecurringMasters(int limit, int offset)
```

Returns active recurring master records. Recurring masters store the recurring schedule (cron expression or fixed interval) and spawn child jobs for each firing.

## Jobs whose stored data cannot be read

`findJobs`, `getDependants`, `getBatchChildren` and `getJobDetail` decode a job's stored data: its payload,
parameters, callbacks and trace context. `getJobDetail` also decrypts the result. This node may be unable
to decode one of them: the JSON is damaged, a MongoDB value has the wrong type, the encryption key was
removed, or a newer Ratchet version wrote it. The trace context is not encrypted, so only damage makes it
unreadable. These reads do not decrypt the signal payload, so a removed key does not mark a job because of
it. They still return such a job, with `JobSummary.dataUnreadable()` set to `true`. The other summary
fields come from the stored row as usual.

For such a job, `getJobDetail` returns `params`, `traceContext` and `jobResult` as `null`. When only the
result cannot be decrypted, `getJobDetail` shows the parameters and trace context, returns `jobResult` as
`null` and sets `dataUnreadable()` to `true`.

A list and the detail view can disagree about one job. Lists do not read the result, so a job whose result
alone cannot be decrypted has `dataUnreadable()` set to `false` in `findJobs` and `true` in
`getJobDetail`.

`getRecurringMasters`, and `findJobs` with `types` set to `RECURRING`, do the same for a recurring schedule
whose payload or callbacks cannot be decoded. They also mark a schedule without a payload and, on MongoDB, a
schedule whose tags array is damaged, because no node can start jobs from it. Its `targetClass()` and
`methodName()` are `null`, because they come from the payload.

During a rolling upgrade, an older node sets `dataUnreadable()` to `true` for a job that a newer node wrote.
A node that runs the newer version can read the job.

A key service that does not answer and a database error still make the call fail. Both can pass on their
own, so the job is not marked. A job whose payload, callbacks or parameter values also hold a removed key or
damaged ciphertext is marked, because it stays unreadable when the key service answers again. A recurring
schedule whose payload or callbacks hold one is marked in the same way. The order in which Ratchet reads
the values does not change the result.

To fix such a job, see
[Stored data of a job cannot be read](../troubleshooting/common-issues.md#stored-data-of-a-job-cannot-be-read).

## Pagination

`JobPage<T>` contains:

| Field | Meaning |
|---|---|
| `items()` | Results on this page |
| `totalCount()` | Total matches, or `-1` when counting was skipped |
| `limit()` | Requested page size |
| `offset()` | Zero-based offset |
| `hasMore()` | Whether another page is available |
| `nextCursor()` | Cursor token for cursor-aware stores, or null |

For large datasets, prefer filters that set `skipCount(true)` and use `nextCursor()` when your store returns one:

```java
JobFilter filter = JobFilter.builder()
    .statuses(JobStatus.FAILED)
    .skipCount(true)
    .cursor(previousCursor)
    .build();

JobPage<JobSummary> failedJobs = jobs.findJobs(filter, 100, 0);
String nextCursor = failedJobs.nextCursor();
```

## Authorization

The reference implementation applies the configured `JobAuthorizationPolicy` to single-job reads. List queries are scoped by `JobAuthorizationPolicy.filterForPrincipal()` before they reach the store. The policy receives the normalized filter. The service also normalizes any keys or tags the policy adds, so a policy tag of `Team-A` matches the stored tag `team-a`.

```java
public JobFilter filterForPrincipal(JobFilter filter, String principal) {
    return filter.toBuilder()
        .callerPrincipal(principal)
        .build();
}
```

Use `filter.toBuilder()` when adding authorization constraints so you do not discard the caller's original filters.

## See also

- [JobSchedulerService Reference](./job-scheduler-service)
- [JobBuilder Reference](./job-builder)
- [Job Lifecycle](../concepts/job-lifecycle)
- [Persistence](../concepts/persistence)
