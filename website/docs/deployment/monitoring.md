---
sidebar_position: 13
title: Monitoring
description: Micrometer metrics, event-based monitoring, health checks, and alerting patterns for Ratchet deployments
---

# Monitoring

Ratchet provides two monitoring channels: Micrometer metrics for quantitative dashboards and alerts, and the event system for real-time programmatic observation.

## Micrometer integration

### Setup

Add the Micrometer module:

```xml
<dependency>
  <groupId>run.ratchet</groupId>
  <artifactId>ratchet-micrometer</artifactId>
  <version>0.7.0</version>
</dependency>
```

`ratchet-micrometer` ships a default `SimpleMeterRegistry`, so a registry is always present. To send metrics to a real backend such as Prometheus, override the default with an `@Alternative` producer:

```java
@Produces
@Alternative
@Priority(2000)
@Singleton // @Singleton avoids a Weld proxy on the abstract MeterRegistry (WELD-001435)
public MeterRegistry meterRegistry() {
    return new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
}
```

The `MicrometerMetricsCollector` is annotated `@Alternative @Priority(1000)`, so it automatically overrides the default `NoOpMetricsCollector` when the module is on the classpath.

You can install `ratchet-otel` beside `ratchet-micrometer`. In that combination, OpenTelemetry's
priority-1100 adapter handles tracing while Micrometer continues to publish metrics. If both
modules are present, Ratchet deliberately chooses direct OpenTelemetry tracing instead of the
Micrometer tracing bridge. A custom tracing collector with a priority above 1100 overrides both.

### Published metrics

| Metric | Type | Tags | Description |
|--------|------|------|-------------|
| `ratchet.jobs.started` | Counter | `type`, `priority` | Job execution attempts started |
| `ratchet.batch.size` | Distribution summary | — | Children in each finished batch |
| `ratchet.batch.succeeded` | Counter | — | Successful children in finished batches |
| `ratchet.batch.failed` | Counter | — | Failed children in finished batches |
| `ratchet.batch.elapsed` | Timer | — | Elapsed time of each finished batch |
| `ratchet.batch.child.run` | Timer | — | Combined run time of the children in each finished batch |
| `ratchet.jobs.completed` | Counter | `type` | Job execution attempts completed successfully, plus one for each [successful batch](../advanced/metrics-collection.md#batch-samples) |
| `ratchet.jobs.failed` | Counter | `type`, `family` | Failed attempts, grouped by bounded exception family |
| `ratchet.jobs.duration` | Timer | `type` | Wall-clock duration of successful attempts, and of each [successful batch](../advanced/metrics-collection.md#batch-samples) |
| `ratchet.jobs.target_missing` | Counter | `type` | Claims this node gave up because it does not have the class, method, callback or workflow condition of the job, and scans that left a finished batch open for the same reason. Counted before the job is written back, so it includes a write that is refused because another node already has the job |
| `ratchet.store.final.state.lost` | Counter | `kind` | Failed final saves of a `checkpoint` or `progress` report. Claim fence rejections do not count. Check the warning for the job ID and cause. |
| `ratchet.store.finalization.retries` | Counter | `type` | Store, key or workflow failures during the quick tries of a success write |
| `ratchet.store.finalization.minimal_success` | Counter | `type` | Jobs that succeeded with a marker in place of the result, because the database refused the result value |
| `ratchet.store.finalization.stuck` | Counter | `type` | Jobs whose body succeeded, but for which Ratchet failed twice to prepare the result, or could not confirm the success write after the quick tries. The worker keeps trying, without rerunning the body, until the write is confirmed, the claim is gone or the node stops. A job can count once for each of the two |
| `ratchet.store.claim.transient_failures` | Counter | `execution_type` | Transient store conflicts on the claim path |
| `ratchet.poller.claimed.jobs` | Counter | `execution_type` | Number of jobs claimed |
| `ratchet.submission.gate.rejections` | Counter | `execution_type`, `gate_status` | Claimed jobs blocked by a local submission gate |
| `ratchet.recurring.skipped` | Counter | | Runs of recurring jobs that Ratchet did not create, because the [overlap policy](../concepts/scheduling.md#overlapping-runs) is `SKIP` and an earlier run was still active |
| `ratchet.wakeup.local` | Counter | `source` | Direct local poller wakeups after new work |
| `ratchet.execution.target.fallback` | Counter | `requested_target`, `effective_target` | Requested executor target was unavailable and Ratchet used a fallback pool |
| `ratchet.wakeup.cluster.publish` | Counter | `transport`, `outcome` | Cluster wakeup publish attempts |
| `ratchet.wakeup.cluster.receive` | Counter | `transport`, `outcome` | Cluster wakeup messages observed by a receiver |
| `ratchet.callbacks.failed` | Counter | `type`, `family` | `onSuccess` or `onFailure` callback failures; these do not fail the parent job |
| `ratchet.signal.waiting` | Counter | `type`, `signal_key` | Jobs created in `WAITING` for a signal |
| `ratchet.signal.delivered` | Counter | `type`, `signal_key`, `outcome` | Signal deliveries that moved a job to `PENDING` |
| `ratchet.signal.timed_out` | Counter | `type`, `signal_key` | Signal waits that expired |
| `ratchet.signal.cancelled` | Counter | `type`, `signal_key` | Signal waits cancelled before delivery |
| `ratchet.store.operation` | Timer | `store`, `operation`, `outcome` | Timed store operations on claim and execution hot paths |
| `ratchet.poller.breaker.state` | Gauge | `breaker` | Poller claim-breaker state: `0` closed/unknown, `1` half-open, `2` open |
| `ratchet.circuit.breaker.state` | Gauge | `service`, `profile` | Application circuit-breaker state: `0` closed/unknown, `1` half-open, `2` open |
| `ratchet.queue.jobs` | Gauge | `status` | Current jobs by status: `PENDING`, `RUNNING`, `WAITING`, `PAUSED`, `FAILED`, `SUCCEEDED`, `CANCELED` |
| `ratchet.queue.ready` | Gauge | — | Pending jobs that are due and wait for a worker. The parent job of an open batch does not count; its due children do. |
| `ratchet.queue.stuck` | Gauge | — | Running jobs whose pickup timestamp is more than five minutes old |
| `ratchet.queue.pending.type` | Gauge | `type` | Pending jobs by job type; zero when a type has no pending jobs |
| `ratchet.queue.pending.priority` | Gauge | `priority` | Pending jobs by priority; zero when a priority has no pending jobs |
| `ratchet.queue.wait.p95` | Gauge | — | 95th percentile of the time from when a job was due to when its run started, in milliseconds, for jobs that succeeded in the last hour and have a recorded wait; zero when there are none. See [what the wait includes](../advanced/metrics-collection.md#queue-wait). |
| `ratchet.queue.oldest.pending.age` | Gauge | — | Seconds since the scheduled run time of the oldest job in `ratchet.queue.ready`; zero when there is none |
| `ratchet.encryption.integrity.violations` | Counter | `surface` | A row marked as encrypted contained plaintext. The read succeeds, but the writer or rollout needs investigation. |
| `ratchet.encryption.envelope.version_skew` | Counter | `version_gap` | A newer envelope reached this node. `next`, `multiple_versions_ahead`, and `not_newer` keep the diagnostic bounded; Ratchet releases valid newer jobs for an upgraded peer and leaves recurring schedules for it. |

Queue-health gauges read `JobQueryService.getQueueHealth()`, which runs several aggregate store queries. The snapshot is cached for 15 seconds per node, and values are zero when the store lacks the `JobAnalyticsStore` capability. A failed refresh keeps the previous snapshot and waits 15 seconds before retrying; values are `NaN` until the first successful fetch. The oldest pending age is calculated at each read.

Each batch has a parent job that no worker ever runs. It is `PENDING` while the batch is open and not paused. `ratchet.queue.jobs`, `ratchet.queue.pending.type` and `ratchet.queue.pending.priority` count it as pending. `ratchet.queue.ready` and `ratchet.queue.oldest.pending.age` leave it out, so a batch adds only its items that wait for a worker.

To disable these gauges and their queries, add this filter before the scheduler starts:

```java
registry.config().meterFilter(
    MeterFilter.deny(id -> id.getName().startsWith("ratchet.queue")));
```

The `type` tag corresponds to `JobType` (`SINGLE`, `RECURRING`, `BATCH`, `CHAIN`, `WORKFLOW`, `SYSTEM`). The `priority` tag corresponds to `JobPriority` (`LOWEST`, `LOW`, `NORMAL`, `HIGH`, `CRITICAL`). The `family` tag corresponds to `ExceptionFamily`, a coarse classification of the failure cause rather than the raw exception class name.

`MicrometerMetricTagPolicy` keeps string-valued tags bounded. Framework values pass through, blanks become `UNKNOWN`, and unrecognized values become `OTHER`. Signal keys are application strings and collapse to `OTHER` unless you explicitly allowlist selected keys. See [Metrics Collection](../advanced/metrics-collection.md#published-metrics) for the tag-policy details.

### Grafana dashboard queries

**Job throughput (Prometheus):**
```text
rate(ratchet_jobs_completed_total[5m])
```

**Failure rate:**
```text
rate(ratchet_jobs_failed_total[5m])
  / (rate(ratchet_jobs_completed_total[5m]) + rate(ratchet_jobs_failed_total[5m]))
```

**P95 execution time:**
```text
histogram_quantile(0.95, rate(ratchet_jobs_duration_seconds_bucket[5m]))
```

**Failures by exception family:**
```text
topk(5, sum by (family) (rate(ratchet_jobs_failed_total[5m])))
```

### Custom `MetricsCollector`

If you need different metric names, additional tags, or a non-Micrometer backend, implement the `MetricsCollector` SPI. Its callbacks cover job outcomes, success finalization, claims and gates, wakeups and executor routing, callback and signal events, store timing, poller and application circuit breakers, and encryption integrity/version signals.

The example below is intentionally partial: it records two basic job outcomes and drops every other signal. Extending `NoOpMetricsCollector` is convenient when that is what you want. For a production replacement, review every callback in [Metrics Collection](../advanced/metrics-collection.md#metricscollector-spi) and either export it or delegate it to a complete collector.

```java
public class MyMetricsCollector extends NoOpMetricsCollector {

    @Override
    public void jobStarted(UUID jobId, JobType type, JobPriority priority) {
        // record your metric
    }

    @Override
    public void jobFailed(UUID jobId, JobType type, Throwable cause, int attempt) {
        // record your metric
    }
}
```

Register your implementation as a CDI alternative with a higher priority than 1000 to override the Micrometer collector.

## Event-based monitoring

The event system provides fine-grained lifecycle notifications. Unlike metrics (which are aggregated counters/timers), events carry full context about individual job executions.

### CDI observers

```java
@ApplicationScoped
public class JobMonitor {

    public void onStarted(@Observes JobStartedEvent event) {
        log.info("Job {} started on node {}", event.getJobId(), event.getNodeId());
    }

    public void onCompleted(@Observes JobCompletedEvent event) {
        log.info("Job {} completed in {}ms",
            event.getJobId(), event.getExecutionTimeMs());
    }

    public void onFailed(@Observes JobFailedEvent event) {
        log.error("Job {} failed (attempt {}): {}",
            event.getJobId(), event.getRetryAttempt(), event.getErrorMessage());
    }

    public void onRetrying(@Observes JobRetryingEvent event) {
        log.warn("Job {} retrying (attempt {}): {}",
            event.getJobId(), event.getRetryAttempt(), event.getErrorMessage());
    }

    public void onExecutionTimeout(@Observes JobExecutionTimedOutEvent event) {
        // Dispatch external alerts on an application-managed executor: observers are synchronous.
        timeoutAlertExecutor.execute(() -> alertOps(
            "Job " + event.getJobId() + " exceeded " + event.getExecutionTimeout()));
    }

    public void onDlq(@Observes JobDlqEvent event) {
        // Alert: job exhausted all retries
        alertOps("Job " + event.getJobId() + " moved to DLQ: " + event.getErrorMessage());
    }
}
```

### Programmatic listeners

For dynamic registration (useful in frameworks or libraries that can't use CDI observers):

```java
scheduler.addEventListener(event -> {
    if (event instanceof JobFailedEvent failed) {
        log.error("Job {} failed (attempt {}): {}",
            failed.getJobId(), failed.getRetryAttempt(), failed.getErrorMessage());
    }
});
```

For aggregate poll-cycle and throughput metrics, use the `MetricsCollector` SPI (or the Micrometer module) rather than the event system. Events carry per-job context, not cycle-level summaries.

### Event types

| Event | When fired |
|-------|-----------|
| `JobStartedEvent` | Worker begins executing a job |
| `JobCompletedEvent` | Job finished successfully |
| `JobFailedEvent` | Job reached terminal `FAILED` state |
| `JobRetryingEvent` | Job failed but will be retried |
| `JobDlqEvent` | Job entered terminal dead-letter/FAILED handling |
| `JobExecutionTimedOutEvent` | Running job exceeded its configured execution timeout |
| `JobCancelledEvent` | Job was cancelled via API |
| `BatchCompletingEvent` | All children in a batch have finished |
| `ChainStartedEvent` | A chained job was triggered by its parent |
| `WorkflowBranchTriggeredEvent` | A conditional branch was activated |

## Health checks

### Node heartbeat check

Query the `scheduler_node` table to verify all expected nodes are alive (MySQL syntax):

```sql
SELECT node_id, heartbeat_ts,
       TIMESTAMPDIFF(SECOND, heartbeat_ts, NOW()) AS seconds_stale
FROM scheduler_node
WHERE heartbeat_ts < NOW() - INTERVAL 2 MINUTE;
```

Any rows returned indicate stale nodes. For programmatic health checks:

```java
@ApplicationScoped
public class RatchetHealthCheck {

    @Inject
    NodeStore nodeStore;

    public boolean isHealthy() {
        Instant cutoff = Instant.now().minus(Duration.ofMinutes(2));
        return nodeStore.findInactiveNodesSince(cutoff).isEmpty();
    }
}
```

### Queue depth check

Monitor the number of pending jobs to detect backlog:

```sql
-- PENDING is live state on scheduler_job_queue (priority is denormalized there).
SELECT priority, COUNT(*) as pending_count
FROM scheduler_job_queue
WHERE status = 'PENDING'
GROUP BY priority;
```

Alert if `CRITICAL` or `HIGH` jobs have been pending for more than a few seconds.

### DLQ check

Jobs in the dead-letter queue need human attention:

```sql
SELECT COUNT(*)
FROM scheduler_job
WHERE terminal_status = 'FAILED';
```

Wire this into your alerting system. The durable `scheduler_job` row remains the source of truth
after its live `scheduler_job_queue` row is removed.

## Alerting recommendations

| Condition | Severity | Action |
|-----------|----------|--------|
| DLQ count > 0 | **Critical** | Investigate and retry or archive |
| Failure rate > 5% (5min window) | **Warning** | Check logs for systematic errors |
| P95 duration > 2x normal | **Warning** | Check for resource contention or slow dependencies |
| Node heartbeat stale > 2min | **Critical** | Node may be down; check process health |
| Pending CRITICAL jobs > 30s | **Critical** | Cluster may be overloaded |
| Pending queue depth growing | **Warning** | Scale up nodes or increase thread pool |
| `ratchet.queue.stuck` > 0 | **Warning** | Check long-running jobs and worker health |
| `ratchet.queue.oldest.pending.age` keeps rising | **Warning** | Check poller health, available workers, and queue capacity |
| `ratchet.store.finalization.stuck` > 0 | **Critical** | Check the logged cause: a store that is down or read-only, a row that the store refuses, key availability or envelope versions |
| `ratchet.poller.breaker.state` remains `2` | **Critical** | Investigate claim-path store failures |
| `ratchet.encryption.integrity.violations` > 0 | **Critical** | Investigate a downgrade, lagging writer, or encryption bug |
| `ratchet.encryption.envelope.version_skew` persists after rollout | **Warning** | Find and upgrade the lagging node |
| `ratchet.jobs.target_missing` rises after rollout | **Warning** | Find the node with the old application version, or the job whose class was removed |
| `ratchet.recurring.skipped` keeps rising | **Warning** | Find the recurring job whose runs take longer than the time between its fire times, or whose run is paused |

## See also

- [Event System](../api-reference/event-system.md) -- Complete event type reference
- [Metrics Collection](../advanced/metrics-collection.md) -- Advanced custom metrics patterns
- [Troubleshooting](./troubleshooting.md) -- Diagnosing common deployment issues
