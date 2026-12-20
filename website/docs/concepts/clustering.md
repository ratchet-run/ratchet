---
sidebar_position: 11
title: Clustering
description: ClusterCoordinator SPI, database-backed coordination, node identity, and multi-node consistency
---

# Clustering

Ratchet is designed to run on multiple nodes without additional coordination infrastructure. The database is the shared state, `SKIP LOCKED` ensures safe concurrent job claiming, and `scheduler_lock` provides singleton execution for recurring scans. For lower wakeup latency, the `ClusterCoordinator` SPI adds cross-node wakeup notifications.

## Multi-Node Architecture

<div class="docs-diagram" role="img" aria-label="Ratchet multi-node architecture: each application node runs its own poller and workers, and all nodes coordinate through the shared store using SKIP LOCKED, node heartbeats, and scheduler locks.">
  <div class="docs-diagram-row">
    <div class="docs-diagram-card docs-diagram-card--active">
      <strong>Node A</strong>
      <small>Poller + workers claim their own jobs.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--active">
      <strong>Node B</strong>
      <small>Runs independently; no master node.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--active">
      <strong>Node C</strong>
      <small>Uses the same store-backed coordination rules.</small>
    </div>
  </div>

  <div class="docs-diagram-connector">
    <span>`SELECT ... FOR UPDATE SKIP LOCKED` gives each node a disjoint claim set</span>
  </div>

  <div class="docs-diagram-row">
    <div class="docs-diagram-card docs-diagram-card--store">
      <strong>scheduler_job_queue</strong>
      <small>Hot PENDING/RUNNING/PAUSED/WAITING state and claim ownership.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--store">
      <strong>scheduler_node</strong>
      <small>Node registration and heartbeat timestamps.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--store">
      <strong>scheduler_lock</strong>
      <small>Leases for singleton recurring scans and startup cleanup.</small>
    </div>
  </div>
</div>

Each node runs its own Poller, claims its own subset of jobs, and executes them independently. No node is special: there is no "master" or "coordinator" node. The database is the single source of truth.

## How SKIP LOCKED Provides Cluster Safety

The core guarantee: **no two nodes will claim the same job**. This is enforced at the database level through `SELECT ... FOR UPDATE SKIP LOCKED`:

```sql
-- Node A runs:
SELECT job_id FROM scheduler_job_queue
WHERE status = 'PENDING' AND scheduled_time <= NOW()
ORDER BY (priority + age_boost) DESC, scheduled_time ASC
FOR UPDATE SKIP LOCKED
LIMIT 50;

-- Node B runs the same query simultaneously:
-- Jobs locked by Node A are silently skipped
-- Node B gets a disjoint set of jobs
```

SQL stores use `SKIP LOCKED`, and the MongoDB store uses atomic document updates. These are the foundation of Ratchet's multi-node execution; no external coordination service is required for ordinary job claiming.

## StartupCoordinator

Destructive startup tasks are coordinated separately from wakeups. Ratchet's default `StartupCoordinator` uses a store-backed lease so only one node at a time runs the optional [cleanup of recurring schedules](../deployment/configuration-reference.md#cleanup-of-recurring-schedules):

```java
@Incubating
public interface StartupCoordinator {
    boolean tryAcquire(String actionName, Duration leaseTtl);
    void release(String actionName);
}
```

This is distinct from `ClusterCoordinator`: startup cleanup uses store-backed leases by default, while `ClusterCoordinator` remains optional and wakeup-focused.

## ClusterCoordinator SPI

While `SKIP LOCKED` guarantees correctness, it doesn't guarantee responsiveness. Without coordination, a job submitted on Node A won't be noticed by Node B until Node B's next poll cycle (which could be up to 60 seconds in deep idle).

The `ClusterCoordinator` SPI bridges this gap:

```java
@Incubating
public interface ClusterCoordinator extends AutoCloseable {
    void notifyNewWork(JobPriority priority, NodeIdentity source, String executionTarget);
    void registerWakeupListener(Consumer<JobWakeupHint> listener);
    void close();
}
```

### How It Works

1. When a job is submitted with immediate or CRITICAL priority, the engine calls `ClusterCoordinator.notifyNewWork(priority, source, executionTarget)`
2. The coordinator broadcasts this notification to all cluster nodes
3. Each node's Poller has registered a wakeup listener via `registerWakeupListener()`
4. When the notification arrives, the Poller exits deep idle and enters burst mode (500ms polling)

### Default: NoOpClusterCoordinator

The default implementation does nothing; wakeup notifications are only delivered locally. This is correct for single-node deployments and acceptable for multi-node deployments where sub-second latency isn't critical.

With the no-op coordinator, jobs submitted on Node A will be picked up by Node B at the next natural poll cycle. The adaptive polling algorithm ensures this happens within seconds during active periods, or up to 60 seconds during deep idle.

### First-party coordinator modules

For push-based wakeups you normally do not write any code: add one of the shipped coordinator modules (PostgreSQL `LISTEN`/`NOTIFY`, JMS, Hazelcast, or Infinispan) and it activates by dependency. See the [Cluster Coordinators](/deployment/cluster-coordinators) operator guide for setup, delivery guarantees, and the polling fallback floor.

### Implementing a custom ClusterCoordinator

When none of the shipped modules fit, you can implement `ClusterCoordinator` using any messaging technology available in your environment:

**JMS-based (Jakarta EE native):** publish a best-effort wakeup message to a shared topic and
invoke registered listeners from a message-driven bean or other container-managed consumer.

**Infinispan/JGroups-based:**

```java
@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class InfinispanClusterCoordinator implements ClusterCoordinator {

    @Inject
    private CacheContainer cacheContainer;

    private Consumer<JobWakeupHint> wakeupListener;

    @Override
    public void notifyNewWork(JobPriority priority, NodeIdentity source, String executionTarget) {
        // Publish to Infinispan cluster-wide topic
        cacheContainer.getCache("ratchet-wakeup")
            .put("wakeup-" + System.currentTimeMillis(), priority.name());
    }

    @Override
    public void registerWakeupListener(Consumer<JobWakeupHint> listener) {
        this.wakeupListener = listener;
        // Register Infinispan listener for cache events
    }

    @Override
    public void close() {
        // Release Infinispan resources
    }
}
```

The SPI is intentionally minimal (`notifyNewWork`, `registerWakeupListener`, and `close`), so it can be implemented over any pub/sub mechanism.

## Node Identity

Each node needs a unique identifier for job claiming (`picked_by`), distributed locks, and heartbeat registration. The `NodeIdentityProvider` SPI provides this:

```java
@Incubating
public interface NodeIdentityProvider {
    String getNodeId();
}
```

### Default: DefaultNodeIdentityProvider

The default implementation constructs the node ID as `hostname-PID-<8-char UUID>` (falling back to a bare random UUID when hostname resolution fails), providing uniqueness across machines and across multiple instances on the same machine. This generated ID changes on every restart, which is allowed. Set `ratchet.node.id` or use a custom provider to keep the ID across restarts. A restarted node then recovers its previous claims and permits as it starts, instead of after the orphan grace period.

### Custom Implementation

For environments where hostname-based IDs aren't unique or stable (e.g., containers with synthetic hostnames), provide a custom implementation:

```java
@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class KubernetesNodeIdentityProvider implements NodeIdentityProvider {

    private final String nodeId;

    public KubernetesNodeIdentityProvider() {
        // Use Kubernetes pod name as node ID
        this.nodeId = System.getenv("HOSTNAME");
    }

    @Override
    public String getNodeId() {
        return nodeId;
    }
}
```

The node ID must be:
- **Unique** among the live nodes in the cluster
- **Fixed** while the node runs. It may change on restart, as the default ID does.
- **Reasonable length** (stored in `VARCHAR(64)` columns)

The runtime registers and heartbeats every node in `scheduler_node` under this ID, including nodes with a custom provider. A custom provider supplies only the ID.

## Node Registration and Heartbeat

Nodes register themselves in the `scheduler_node` table on startup and update their `heartbeat_ts` timestamp periodically via heartbeats. The interval is `ratchet.node.heartbeat-interval-seconds` (default 10). With dynamic heartbeats on, which is the default, the `DynamicHeartbeatCalculator` adjusts it to the load. A quiet node can wait up to twice the configured interval.

If the first heartbeat at startup fails, the node does not start. If a later heartbeat fails, the node tries again after a quarter of the configured interval, rounded down to whole seconds, but waits at least one second. With the default interval, that is 2 seconds. It keeps trying until a heartbeat succeeds.

Other nodes recover a node's jobs once its last heartbeat is older than `ratchet.node.orphan-grace-seconds` (default 60). The grace period must be at least three times the heartbeat interval, so that one heartbeat that fails quickly does not make a healthy node look dead. Ratchet does not start with a shorter one. A heartbeat call that hangs uses up the grace period too, so make it longer if calls to your database can take many seconds.

| `node_id` | `heartbeat_ts` | `started_at` |
|-----------|----------------|--------------|
| `node-a` | `2024-03-15 10:00:05` | `2024-03-15 09:58:00` |
| `node-b` | `2024-03-15 10:00:03` | `2024-03-15 09:58:30` |
| `node-c` | `2024-03-15 09:55:00` | `2024-03-15 09:40:00` |

## Orphan Recovery

If a node crashes, orphan recovery finds its old RUNNING claims after the heartbeat grace period. It also finds claims with no owner.

Recovery closes the lost attempt's RUNNING execution row as FAILED with the message "The node running this attempt stopped before it finished; orphan recovery took the job back."

Each scan also closes up to 500 execution rows still RUNNING whose job is no longer running and has not changed for the orphan grace period. These can follow a failed save or come from older versions. Rows of a job that is running again stay open. The row closes as FAILED with the message "This attempt never recorded its outcome before its job moved on, so a cleanup scan closed it; the outcome is unknown." If the worker saves its own row later, its result replaces the message.

A scan works in pages of up to 500 claims. Each page runs in its own transaction. The limits are fixed.

Each page returns claims below the crash limit to PENDING and adds one to their crash count. The limit is `ratchet.node.max-crash-redeliveries`, which defaults to 3. For claims at the limit, the store first moves them out of the scan window for one grace period. It then hands them to the engine to fail through the normal completion path. The job enters the DLQ and runs `onFailure` if its payload can be loaded. Application retry counts are unchanged. The engine tries each page's exhausted claims in a random order, so a claim that is slow to fail, or cannot be failed, does not hold back the others from one scan to the next.

A scan stops after 20 pages or 10 seconds. It logs when either limit stops it early, and the next scan carries on.

The orphan recovery lease is not a fence. A scan can outlive its lease. Without a `LockStore`, every node scans at once. Overlapping scans are safe: each store re-checks a claim in the statement that changes it, so two scans cannot both recover the same claim, and every completion is fenced on the claim sequence. How a page confirms that a claim's owner has stopped depends on the store; see [Singleton lease lifetimes](../deployment/cluster-configuration.md#singleton-lease-lifetimes).

On restart, a node pages through all of its own claims before it claims anything. This has no page or time limit, because no periodic scan sees those claims once the restarted node is heartbeating again. Exhausted claims stay RUNNING with their owner cleared. The next orphan scan can fail them after the claim grace period. Other nodes continue to use the heartbeat and claim-age checks.

Before it claims any job, a starting node also deletes the resource permits left under its node id. This runs for every `NodeIdentityProvider`. Startup cleanup follows recovery of the node's own claims. Both find only what a previous run left under the same ID. If the ID changed on restart, as the default ID does, periodic orphan recovery reclaims the old ID's claims and permits and deletes its row once its heartbeat is older than the orphan grace period. Periodic orphan recovery also cleans stale and missing-node permits.


## Distributed Locking

Certain operations must execute on only one node at a time:
- DLQ purge
- Recurring job scheduling
- Job archiving

Ratchet uses database-backed distributed locks via the `LockStore` SPI:

```java
boolean acquired = lockStore.tryLock(
    "dlqPurger",
    Duration.ofMinutes(10),
    nodeIdentityProvider.getNodeId()
);
```

The lock is stored in the `scheduler_lock` table with:
- Lock name (e.g., "dlqPurger")
- Owning node ID
- Expiration time (auto-releases if the holder crashes)

Locks expire automatically after the specified duration, preventing deadlocks if the holder crashes without releasing.

## Recurring Job Coordination

Recurring jobs require special handling in a cluster. Without coordination, multiple nodes would each create the next recurring execution, resulting in duplicate runs.

Ratchet handles this through the `RecurringScheduler`, which uses:

1. **Business key uniqueness:** Each recurring job's business key (from `@Recurring.id()` or the programmatic `withBusinessKey()`) is active-unique. Only one active (PENDING/RUNNING) job can exist with a given business key.
2. **Distributed locking:** The recurring scheduler acquires a lock before scheduling the next execution, preventing race conditions between nodes.
3. **Declared schedules:** A node fires an `@Recurring` schedule only if its own code declares it. Nodes with different code can share a store.

### Redeployment Handling

When you deploy a new version with changed `@Recurring` methods, node by node:

1. **Added method:** The new nodes store the schedule and fire it. Old nodes do not fire it and do not delete it, also when one of them restarts.
2. **Changed method:** Each node stores its own settings at startup, so the node that registers last decides them.
3. **Removed method:** Old nodes fire the schedule until the last one stops. After that the schedule stays stored but does not fire, and you can cancel it. See [Removing an `@Recurring` method](./scheduling.md#removing-an-recurring-method).

If a node cannot store one of its schedules at startup, for example because the store refuses it, the result depends on the platform. A Spring Boot or Micronaut application refuses to start, so a faulty version stops at the first node. On Jakarta EE and Quarkus, the node keeps running, fires its other schedules and tries again. See [Which nodes fire an `@Recurring` schedule](./scheduling.md#which-nodes-fire-an-recurring-schedule).

Nodes with a Ratchet version before 0.7.0 still delete the schedules that they do not declare, every time one of them starts.

Each node plans its own scans for due schedules, and only one node scans at a time. A node that finds another one scanning tries again after `ratchet.recurring.poll-ms`.

```java
// Cancel recurring jobs by tag (e.g., during feature toggle)
int canceled = scheduler.cancelRecurringJobsByTag("deprecated-feature");

// Cancel by business key (e.g., replacing a specific schedule)
int canceled = scheduler.cancelRecurringJobByBusinessKey("hourly-report");
```

## When an engine task fails

An error such as `NoClassDefFoundError` in an engine task does not stop later runs of that task.
This covers the heartbeat, the recurring job scan, the recovery scans and the retry buffer. The
node keeps claiming jobs.

Ratchet logs the first error with its stack trace. If the next runs fail with the same error class,
Ratchet logs it again every ten minutes and sends the other repeats to the debug log. A different
error class, or a run that works, starts this over.

If the executor refuses to plan the next poll or the next recurring job scan, Ratchet logs a
warning and tries again every five seconds.

An `OutOfMemoryError` is different, as the next section explains.

## When the engine runs out of memory

The node stops claiming new jobs if the poller catches an `OutOfMemoryError` or one
escapes a scheduled engine task, such as the heartbeat or the recurring job scan.
This includes errors from the poller's signal timeout scan and its retry write.
Only a restart restores claiming. Clearing drain mode has no effect.

The node tries to keep sending heartbeats and finish jobs it already claimed, including
those in its retry buffer. If it cannot retain a claim, it tries to log the job ID.
If the heap is too full to schedule the next heartbeat, other nodes can treat the node
as dead and recover its jobs.

An `OutOfMemoryError` in a job timeout callback or a write retried on the release
executor does not stop claiming. The same applies to delayed poller wake-ups and
deferred `@Recurring` registration.

An `OutOfMemoryError` in a job body follows the usual job failure and retry rules. Jobs share
the JVM heap. The JVM reports the error on whichever thread asks for memory next, so a job
that uses too much memory can cause an engine thread to fail and stop new claims.

If a supervisor restarts failed processes, consider the JVM option
`-XX:+ExitOnOutOfMemoryError`. It exits the process even when a job runs out of memory.
Heartbeats stop immediately and unfinished claims are subject to [orphan recovery](#orphan-recovery).

## When WildFly is suspended

While a WildFly server is suspended, for example with the `:suspend` operation, it skips tasks that
come due on its managed scheduled executors. The node claims no jobs and sends no heartbeat. Jobs
that already run go on.

After the resume, the heartbeat, the poller, the recurring job scan and the other engine timers
continue without a restart, normally within five seconds. Timers that came due during the suspension
run then. A job that is still running past its timeout times out at that point.

Other nodes see only that the heartbeat has stopped. Once the last heartbeat is older than
`ratchet.node.orphan-grace-seconds`, they recover the node's running jobs, and a job can run twice.
The last heartbeat can already be some time old when the suspension starts, so keep a suspension well
below the grace period, or shut the application down instead.

WildFly logs the error `WFLYEE0110: Failed to run scheduled task` for each call that it skips. Each
waiting timer makes a call at least every five seconds, so a long suspension logs many of these
errors. They are harmless for Ratchet's timers.

This does not cover an application that replaces the `ExecutorProvider` and returns the server's own
scheduler. There, WildFly drops a heartbeat or a job timeout that comes due during the suspension,
and it does not come back.

## Shutdown and rolling replacement

Ratchet's CDI lifecycle performs an orderly, bounded shutdown:

1. **Stop new claims:** An internal drain flag makes subsequent poll cycles skip claiming jobs
2. **Stop background work:** The Poller, recurring scheduler, and maintenance timers stop. The heartbeat keeps running, so other nodes do not treat the draining node as dead
3. **Drain active executions:** The execution coordinator waits for accepted work within the shutdown timeout
4. **Release durable claims:** Remaining RUNNING rows owned by the node return to PENDING without a crash charge, even when workers are still active. Their RUNNING execution rows close as FAILED with the message "The node running this attempt shut down before it finished; the job was released to run again."
5. **Cancel active executions:** A worker still inside its job body is interrupted. A worker that has not started its body does not start it, and a worker that has returned from its body is not interrupted while it records the outcome. Their claims are already released, so the cancellation does not use up a retry attempt
6. **Stop the heartbeat**
7. **Release resources:** Runtime caches and coordinator resources are cleared

This prevents new claims once shutdown starts, but it does not promise that every in-flight job
finishes. Jobs should remain interruptible and idempotent because Ratchet provides at-least-once
execution and may recover an interrupted RUNNING row on another node.

A drain timeout does not consume the crash budget. SIGKILL and node crashes do. An old worker cannot record a job outcome after its claim is released. It may still overwrite its own execution row with the error it saw, or with a note that its result was discarded. The heartbeat runs until the claims are released, so orphan recovery on another node does not take them first unless the heartbeat itself fails.

`DrainController` is an internal implementation detail, not a public health-check API. Application
readiness controls incoming request traffic; it does not control Ratchet's polling loop. For a
rolling Kubernetes deployment, use an application-owned readiness signal and a preStop delay as
shown in the [Kubernetes deployment guide](../deployment/kubernetes.md#rolling-termination).

## Consistency Guarantees

| Guarantee | Mechanism |
|-----------|-----------|
| Current owner writes | Atomic claiming + monotonic `claim_seq` fencing |
| At-least-once delivery | Orphan recovery resets stale RUNNING jobs |
| Idempotency | `idempotency_key` UNIQUE constraint |
| Active-unique business key | Partial unique index on active statuses |
| Single recurring instance | Business key + distributed lock |
| Crash recovery | Orphan recovery timer + lock expiration |

:::info
Ratchet provides **at-least-once** delivery semantics. Each claim advances `claim_seq`; completion, retry, failure, and per-claim reset writes must match the sequence received at claim time. Recovery can leave an older body running, but its writes cannot change the new owner’s recorded outcome or attempts. In rare cases (node crash after execution but before status update), a job may execute twice. If your job logic requires exactly-once semantics, implement idempotency in your business logic (e.g., using the job's idempotency key).
:::

## Related

- [Architecture Overview](./overview.md) -- Module structure and SPI overview
- [Execution Model](./execution-model.md) -- Store-backed claiming details
- [Persistence](./persistence.md) -- Node table, lock table, UUIDv7 generation
- [Scheduling](./scheduling.md) -- Recurring job scheduling and adaptive polling
