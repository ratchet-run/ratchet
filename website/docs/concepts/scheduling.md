---
sidebar_position: 4
title: Scheduling
description: Immediate, delayed, and cron-based job scheduling with adaptive polling
---

# Scheduling

Ratchet supports three scheduling modes: immediate execution, delayed execution, and cron-based recurring schedules. All scheduling operations are transactional -- jobs are persisted atomically with your business data.

## Scheduling Modes

### Immediate Execution

The simplest mode. The job is persisted with `scheduled_time = now` and becomes eligible for the next poll cycle.

```java
// Fire-and-forget (no configuration needed)
scheduler.enqueueNow(() -> emailService.sendWelcome(userId));

// With configuration
scheduler.enqueue(() -> orderService.processOrder(orderId))
    .withPriority(JobPriority.HIGH)
    .withMaxRetries(3)
    .submit();
```

For truly urgent work, mark the job as `immediate()` or use `CRITICAL` priority. This triggers a wakeup notification via the `ClusterCoordinator` SPI, causing all cluster nodes to poll immediately instead of waiting for the next adaptive polling cycle:

```java
scheduler.enqueue(() -> alertService.sendCriticalAlert(incident))
    .withPriority(JobPriority.CRITICAL)  // auto-triggers wakeup
    .submit();

// Or explicitly:
scheduler.enqueue(() -> paymentService.capture(paymentId))
    .immediate()  // triggers cluster wakeup
    .submit();
```

### Delayed Execution

Schedule a job to run after a specified delay:

```java
// Send a reminder in 30 minutes
scheduler.schedule(Duration.ofMinutes(30), () -> reminderService.send(userId))
    .submit();

// Retry with custom delay
scheduler.schedule(Duration.ofHours(1), () -> syncService.retryFailed(batchId))
    .withMaxRetries(5)
    .submit();
```

The delay is computed at submission time: `scheduled_time = now + delay`. The job stays invisible to the Poller until that time passes.

### Cron-Based Recurring

Recurring jobs use Quartz cron expressions (6-7 fields):

```
second minute hour day-of-month month day-of-week [year]
```

#### Annotation-Based (Declarative)

The most common approach for recurring jobs:

```java
@ApplicationScoped
public class MaintenanceService {

    @Recurring(cron = "0 0 2 * * ?", name = "Nightly Cleanup")
    public void performCleanup() {
        // Runs at 2 AM daily (UTC)
    }

    @Recurring(
        cron = "0 */15 * * * ?",
        zone = "America/New_York",
        name = "Health Check",
        priority = 8,
        maxRetries = 5,
        backoffPolicy = BackoffPolicy.EXPONENTIAL,
        tags = {"health", "monitoring"}
    )
    public void healthCheck(JobContext context) {
        context.logger().info("Health check running");
    }
}
```

**Method requirements:**
- Must be `public`
- Must be on a managed bean (`@ApplicationScoped`, `@Stateless`, etc.)
- Must have either no parameters or a single `JobContext` parameter
- Return type can be anything (return values are ignored)

At startup, Ratchet registers each enabled `@Recurring` method using its unique `id` as the business key. See [recurring ids and annotation placement](../api-reference/annotations#recurring-ids-and-annotation-placement) for the rules on overloads and inherited annotations.

#### Programmatic API

For runtime-defined schedules:

```java
scheduler.scheduleRecurring(
        "0 0 * * * ?",
        ZoneId.of("UTC"),
        () -> reportService.generateHourly())
    .withOptions(JobOptions.defaults()
        .withMaxRetries(3)
        .withTimeout(Duration.ofMinutes(10)))
    .withTags(List.of("reports"))
    .withBusinessKey("hourly-report")
    .withMisfirePolicy(RecurringMisfirePolicy.fireOnce())
    .submit();
```

#### Changing a schedule

When you register a schedule whose id or business key is already stored, Ratchet updates the stored schedule. The new definition and the new tags replace the old ones, also when only the tags changed. You can move a schedule from an `@Recurring` method to the programmatic API, or back, by keeping the same id.

When you move a schedule to the programmatic API, it does not fire until your code has registered it.

#### Which nodes fire an `@Recurring` schedule

A node fires the `@Recurring` schedules that its own code declares, and only after it has stored them at startup. Nodes with different code can therefore share a store, for example during a rolling deployment or when several applications use one database. A node that restarts with the old version leaves the schedules of the new version alone.

Schedules from the programmatic API can fire on every node. Both kinds create ordinary jobs, and any node can claim such a job. A node that does not have the class gives the job back, see [Deploy new job classes](../deployment/rolling-upgrades.md#deploy-new-job-classes). If two versions declare the same id with different settings, the node that registered last decides the settings.

If Ratchet cannot store the schedule of a method at startup, the result depends on the platform. On Jakarta EE and Quarkus, the node logs an error and fires its other schedules. It tries again after half a second, and after ten attempts every 60 seconds. On Spring Boot and Micronaut, the application does not start.

Where Ratchet has no managed scheduled executor, it tries only once. If the store reports an error, the start fails. If there is no error but the schedule is not in the store afterwards, Ratchet logs an error, and the schedule does not fire until you restart the node.

#### Removing an `@Recurring` method

When you remove or disable a method, or change its id, its schedule stays stored and still appears in queries. It does not fire once no running node declares it.

At startup, each node logs the stored schedules that its own code does not declare. Another node can still fire them, for example during a rolling deployment or when they belong to another application. Canceling a schedule stops it for all nodes, so first check that no running node declares its id. Then cancel it:

```java
scheduler.cancelRecurringJobByBusinessKey("nightly-cleanup");
```

If the method comes back later with the same cron expression and time zone, the stored schedule continues from where it stopped. Its [misfire policy](#downtime-and-misfires) decides how many of the missed runs Ratchet makes up, so a schedule that returns after weeks can create several jobs at once. If the cron expression or the time zone is different, Ratchet drops the missed runs and starts with the first run after the registration.

Ratchet can also delete such schedules itself at startup. This is off by default. Turn it on with [`ratchet.recurring.delete-undeclared-on-startup`](../deployment/configuration-reference.md#cleanup-of-recurring-schedules) only when all nodes on the store run the same code and you never deploy them one by one. Otherwise an old node that restarts deletes the schedules of the new version.

#### Downtime and misfires

When at least two cron occurrences are overdue, the recurring master's persisted misfire policy decides what Ratchet creates:

| Policy | Backlog behavior |
|---|---|
| `RecurringMisfirePolicy.skip()` | Discard every overdue occurrence and resume in the future |
| `RecurringMisfirePolicy.fireOnce()` | Create only the oldest overdue occurrence, then resume in the future |
| `RecurringMisfirePolicy.catchUp(n)` | Create at most `n` overdue occurrences in scheduled order |

The default is `catchUp(11)`, matching Ratchet's earlier bounded catch-up behavior. A single overdue occurrence is not a backlog and runs normally under all three policies. Annotation-based schedules use `misfirePolicy` plus `maxCatchUpExecutions`; the limit is ignored for `SKIP` and `FIRE_ONCE`.

#### Schedules that cannot run

A node skips a due schedule that it cannot read or whose cron expression, time zone or other setting is
not valid. The other schedules still run. Ratchet logs an error that names the schedule and leaves it
stored as it was. See
[Recurring schedule cannot be read or cannot run](../troubleshooting/common-issues.md#recurring-schedule-cannot-be-read-or-cannot-run).

#### Cron Expression Examples

| Expression | Schedule |
|-----------|----------|
| `0 0 2 * * ?` | Every day at 2:00 AM |
| `0 */15 * * * ?` | Every 15 minutes |
| `0 0 9 ? * MON` | Every Monday at 9:00 AM |
| `0 0 0 1 * ?` | First day of every month at midnight |
| `0 30 8 ? * MON-FRI` | Weekdays at 8:30 AM |
| `0 0 */4 * * ?` | Every 4 hours |

#### Timezone Handling

Cron expressions are evaluated in the specified timezone. This matters for schedules that cross DST boundaries:

```java
@Recurring(
    cron = "0 0 2 * * ?",
    zone = "America/New_York"  // respects EST/EDT transitions
)
public void nightlyJob() { ... }
```

If no timezone is specified, UTC is used. When the clock jumps forward, a local time that does not
exist is skipped. When the clock falls back and repeats a local time, Ratchet fires the first
occurrence only. A job submitted or rescheduled after that first occurrence skips the repeated
local time, including when re-enabled by cancelling and submitting again. Use UTC when every nominal
occurrence matters more than local wall-clock behavior.

#### Overlapping runs

Ratchet creates a new job each time a schedule fires. By default, it does not check whether the previous run has finished. If a run takes longer than the time between two fire times, two or more runs of the schedule can execute at the same time, on one node or on several. Catch-up runs after downtime can also overlap.

You can stop this in two ways. If every run that Ratchet creates must execute, make the runs wait for each other. If a late run is worth nothing once the next one is due, skip runs while one is active.

##### Make runs wait for each other

Give the schedule a resource with a limit of 1. Set the limit in a [start-up hook](../deployment/performance-tuning.md#configure-resource-limits), because it must exist before Ratchet registers the schedule:

```java
// In SchedulerLifecycleHook.beforeStart()
scheduler.setResourceLimit(ResourceLimit.of("stock-export", 1));
```

```java
@Recurring(cron = "0 */5 * * * ?", resource = "stock-export")
public void exportStock() { ... }
```

With the programmatic API, call `withResource("stock-export")`. Use a name that no other job uses. All jobs that name the same resource share its limit.

A limit of 1 suits work in which every run that Ratchet creates must execute, one after another. It has these limits:

- It does not bring back missed fire times. After downtime, the [misfire policy](#downtime-and-misfires) decides how many of them become jobs. The default, `catchUp(11)`, creates at most 11, `fireOnce()` creates one and `skip()` creates none.
- Runs queue up. Each run that finds the resource in use waits for it. Nothing limits how many runs wait. If runs keep taking longer than the time between fire times, the queue keeps growing.
- The order is not guaranteed. Waiting runs usually start in the order in which they became due, but a later run can start first.
- A retry wait does not hold the permit. A run gives its permit back when an attempt ends. If the attempt failed, another run can start before the retry.
- A stuck run blocks the others. The permit stays in use until the method returns. The job timeout interrupts a stuck method, but a method that ignores the interrupt keeps the permit.
- Recovery can still cause an overlap. If a node stops sending heartbeats, Ratchet frees its permits. If that node is still running the method, another run can start. Make external side effects idempotent.

##### Skip a run while another one is active

Set the overlap policy to `SKIP`:

```java
@Recurring(cron = "0 */5 * * * ?", overlapPolicy = RecurringOverlapPolicy.SKIP)
public void refreshStock() { ... }
```

With the programmatic API, call `withOverlapPolicy(RecurringOverlapPolicy.SKIP)`. The default is `ALLOW`.

When the schedule fires and an earlier run of it is still active, Ratchet creates no job for that fire time. Nothing makes up for the skipped run. The schedule waits for its next fire time as usual. The metric `ratchet.recurring.skipped` counts each skip, and a `DEBUG` log line names the schedule.

A run is active until its job is `SUCCEEDED`, `FAILED` or `CANCELED`. A job that waits is also active, whether it waits for a worker, a retry or a resource, or is paused. This has some effects:

- A run that stays paused, or waits a long time for its next retry, holds back every later run.
- After downtime, catch-up starts one run at most, whatever the misfire policy allows.
- You can combine `SKIP` with a resource that other jobs use. The schedule then has at most one run in the line for that resource.

`SKIP` looks at jobs, so the method itself can still overlap in these cases:

- When a job times out or is canceled, a method that ignores the interrupt keeps running. A retry or the next run can start beside it.
- If a node stops sending heartbeats, another node runs the job again. If the first node is still running the method, the two executions overlap.
- If you run a finished job again with `retryJob`, Ratchet does not check for other runs of the schedule. The old run can then execute beside a newer one.
- Nodes that run a Ratchet version before 0.7.0 ignore the policy. Set `SKIP` after the last of them has stopped.

Make external side effects idempotent.

##### When the registration fails

If the limit of a resource does not exist when Ratchet registers an `@Recurring` method, the registration fails. Spring Boot and Micronaut applications then do not start. Jakarta EE servers and Quarkus log the error and keep trying, every 60 seconds after the first ten attempts. Until one attempt succeeds, a new schedule is not stored, a stored one keeps its old settings, and this node does not fire it. The same happens if the name is not valid, or if a custom store does not support resource limits or the `SKIP` policy.

If you change the resource or the overlap policy, the stored schedule is updated at the next registration. Runs that already exist keep the resource they were created with.

## The `enqueue` vs `schedule` vs `recurring` API

| Method | Delay | Recurring | Returns |
|--------|-------|-----------|---------|
| `enqueue(task)` | None (immediate) | No | `JobBuilder` |
| `enqueueNow(task)` | None (immediate) | No | `JobHandle` (no further config) |
| `schedule(delay, task)` | Specified duration | No | `JobBuilder` |
| `scheduleRecurring(cron, zone, task)` | Cron-based | Yes | `RecurringJobBuilder` |
| `enqueueBatch(name)` | None | No | `BatchBuilder` |
| `streamingBatch(name)` | None | No | `StreamingBatchBuilder` |

## Idempotency and Deduplication

Every job gets an **idempotency key** -- a globally unique identifier that prevents duplicate creation. By default, a UUID is auto-generated at builder creation time. You can provide a custom key for application-level deduplication:

```java
// Same webhook delivery ID = same job, forever
scheduler.enqueue(() -> processWebhook(payload))
    .withIdempotencyKey(webhookDeliveryId)
    .submit();
```

The ledger keeps idempotency keys after archive and purge. Use [`findIdempotencyKeyHolder`](../api-reference/job-scheduler-service#idempotency-key-lookup) to read a spent key's original job id and whether that job is live, archived or purged. While a row remains, it also reports the job's type and status.

The idempotency key is enforced by a UNIQUE constraint in the database. Submitting a duplicate key returns the original job's handle. A losing submission waits until the winner's transaction ends, then returns the original handle if the winner commits; if it rolls back, submission can proceed. The caller's transaction stays usable. If the winner commits but the original job cannot be looked up, the loser throws `DuplicateIdempotencyKeyException` instead, and the caller's transaction still stays usable. If the two submissions also share a business key, a lookup that finds no job throws `DuplicateBusinessKeyException` and the caller's transaction stays usable. A lookup that fails throws `RatchetTransientStoreException` and marks the transaction rollback-only. On MySQL the wait is bounded by `innodb_lock_wait_timeout`. If the wait times out, submission throws `RatchetTransientStoreException` and marks the caller's transaction rollback-only. Roll it back and retry in a new transaction. With the MongoDB store, the winner's job write commits in its own transaction, so rolling back the winner's caller transaction does not release the key, and the loser returns the original handle.

**Business keys** serve a different purpose -- they prevent concurrent execution of the same logical operation, but allow re-runs after completion:

```java
// Only one sync per user at a time, but re-runs allowed
scheduler.enqueue(() -> syncUser(userId))
    .withBusinessKey("sync-user-" + userId)
    .submit();
```

Business keys are enforced as unique only among active jobs (PENDING, RUNNING, PAUSED, WAITING). Submitting another job with the same business key throws `DuplicateBusinessKeyException`. Retrying does not help until the active job reaches a terminal state and frees the key for reuse.

For consistent behavior across stores, idempotency keys are limited to 36 and business keys to 255
printable ASCII characters after trimming. Ratchet rejects longer or non-ASCII keys before persistence.

| Mechanism | Scope | Lifetime | Use Case |
|-----------|-------|----------|----------|
| Idempotency Key | Globally unique | Forever | Webhook IDs, payment request IDs |
| Business Key | Active-unique | Until terminal state | "One sync per user at a time" |

## Job Priority

Priority determines which jobs are claimed first when multiple are eligible. The `JobPriority` enum defines five levels:

| Priority | Ordinal | Behavior |
|----------|---------|----------|
| `LOWEST` | 0 | Last to be picked up |
| `LOW` | 1 | Below normal |
| `NORMAL` | 2 | Default for all jobs |
| `HIGH` | 3 | Preferred over normal |
| `CRITICAL` | 4 | Picked first; triggers immediate wakeup |

The Poller's claim query orders by **effective priority**, then due time. Effective priority is the persisted priority plus an age-based boost:

```text
effective_priority = priority + floor(wait_minutes / priorityBoostIntervalMinutes)
```

With the default 15-minute boost interval, long-waiting low-priority jobs can outrank newer high-priority jobs. This is intentional starvation prevention. Set `RatchetOptions.builder().store(s -> s.priorityBoostIntervalMinutes(0))` to disable boosting and use raw priority ordering.

```java
scheduler.enqueue(() -> billingService.process(invoice))
    .withPriority(JobPriority.HIGH)
    .submit();
```

:::caution
Priority ordinal values are persisted in the database. Do not reorder or insert between existing enum values -- this would silently corrupt the priority of existing jobs.
:::

## Job Replacement

To replace an existing job with a new definition:

```java
JobHandle newHandle = scheduler.replace(
    existingJobId,
    Duration.ofMinutes(5),
    () -> updatedService.process(newData),
    JobOptions.defaults().withMaxRetries(2)
);
```

The old job is marked as superseded (`superseded_by` column points to the new job), and the new job takes its place. This is useful for debouncing -- replacing a pending job with an updated version instead of creating duplicates.

## Adaptive Polling

The engine doesn't poll at a fixed interval. The `PollingStrategy` dynamically adjusts the polling delay based on job availability patterns:

<div class="docs-diagram" role="img" aria-label="Adaptive polling modes: wakeup signal enters burst mode, idle polls settle into normal mode, and sustained idleness enters deep idle until another wakeup signal.">
  <div class="docs-diagram-flow">
    <div class="docs-diagram-card docs-diagram-card--primary">
      <strong>Wakeup signal</strong>
      <small>Local submission or `ClusterCoordinator.notifyNewWork()` tells the poller to check immediately.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--active">
      <strong>Burst mode</strong>
      <small>500ms delay, aggressive polling, exits after idle threshold.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--muted">
      <strong>Normal mode</strong>
      <small>2-30 second adaptive delay based on rolling job counts and load.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--store">
      <strong>Deep idle</strong>
      <small>60 second delay after 5+ idle minutes; exits immediately on wakeup.</small>
    </div>
  </div>
</div>

The strategy considers multiple factors:

- **Rolling window:** Tracks job counts over the last 10 polls to identify trends
- **Full batch detection:** When consecutive polls return full batches, polling becomes more aggressive
- **Load factor:** Adjusts based on thread pool utilization
- **Idle detection:** Progressive backoff when no jobs are found
- **Deep idle:** Extended delay after 5 minutes of inactivity
- **Burst mode:** Aggressive polling after a wakeup notification

This means Ratchet is responsive to new work (sub-second latency with wakeup) while consuming minimal resources during quiet periods.

## Resource Limiting

Jobs can declare a shared resource they require, enabling cross-job-type concurrency control. Set the resource's limit first, usually at start-up:

```java
// Once, at start-up: at most 5 payment API calls at a time
scheduler.setResourceLimit(ResourceLimit.of("payment-api", 5));

// Limit concurrent payment API calls to the configured pool size
scheduler.enqueue(() -> paymentService.charge(paymentId))
    .withResource("payment-api")
    .submit();
```

A submit that names a resource with no limit throws `ResourceNotConfiguredException` and writes nothing. See [Configure resource limits](../deployment/performance-tuning.md#configure-resource-limits).

When a job with a resource runs, it asks the `ResourcePermitService` for a permit. If the resource is full, the job joins the resource's waiting line and is rescheduled without using a retry. This is distinct from retry logic: the job isn't failing, it's waiting for capacity. A wait is not recorded as an attempt, so it writes no execution row and publishes no `JobStartedEvent`. Waiting jobs get free permits in order of priority, then of waiting time. A released permit makes the next waiter due at once and sends a wake-up hint. Other nodes get the hint only when a `ClusterCoordinator` is configured; without one they find the job at their next poll. A waiter whose job row another transaction holds is skipped, and a wake-up that fails is left to the orphan-recovery sweep or the waiter's own re-check. See [Resource Permit](./execution-model.md#step-details) for the limits of that order.

Recurring schedules accept a resource too, and each run then needs a permit. See [Overlapping runs](#overlapping-runs).

Batch builders can apply a resource to every child with `withResource`. The resource permit count caps how many children run at once without lowering pool-wide concurrency. All jobs using that resource share the same permits. The parent, progress hooks, and workflow branches do not acquire them.

```java
scheduler.enqueueBatch("Payments")
    .forEach(paymentIds, id -> paymentService.charge(id))
    .withResource("payment-api")
    .submit();
```

## Related

- [Execution Model](./execution-model.md) -- How polling and execution work together
- [Job Lifecycle](./job-lifecycle.md) -- State transitions triggered by scheduling
- [Retry Strategies](./retry-strategies.md) -- Backoff between retry attempts
- [Clustering](./clustering.md) -- Wakeup notifications across nodes
