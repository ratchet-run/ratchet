---
sidebar_position: 4
title: Metrics Collection
description: Collecting job execution metrics with the MetricsCollector SPI and Micrometer integration
---

# Metrics Collection

Ratchet provides a `MetricsCollector` SPI that receives callbacks during the job execution lifecycle. The reference implementation ships with a no-op default and a Micrometer adapter module (`ratchet-micrometer`), and you can implement the SPI directly for custom integrations.

## MetricsCollector SPI

`MetricsCollector` covers the job lifecycle and the scheduler paths operators need when work is not progressing normally:

| Area | Callbacks |
|------|-----------|
| Job execution | `jobStarted`, `jobCompleted`, `jobFailed`, `jobTargetMissing` |
| Success finalization | `successFinalizationRetried`, `successFinalizationMinimal`, `successFinalizationStuck` |
| Claim and admission | `claimTransientFailure`, `jobsClaimed`, `gateRejected`, `recurringRunSkipped` |
| Wakeups and routing | `localWakeup`, `executionTargetFallback`, `clusterWakeupPublished`, `clusterWakeupReceived` |
| Callbacks and signals | `callbackFailed`, `signalWaiting`, `signalDelivered`, `signalTimedOut`, `signalCancelled` |
| Final state | `finalStateWriteLost` |
| Store health | `storeOperation` |
| Poller memory failure | `pollerClaimingStopped` |
| Circuit breakers | `pollerBreakerState`, `circuitBreakerState` |
| Payload encryption | `encryptionIntegrityViolation`, `encryptionEnvelopeVersionSkew` |

The first ten methods are required for a direct implementation. The remaining methods have default no-op bodies so the incubating SPI can grow without breaking existing implementations. Treat those defaults as a compatibility mechanism, not a claim that the signals are unimportant. A complete monitoring adapter should make an explicit decision about every callback.

## Default No-Op Collector

When no monitoring integration is configured, `NoOpMetricsCollector` satisfies the injection point without publishing anything. It implements the required callbacks and inherits or retains no-op behavior for the optional ones, so Ratchet runs without a metrics dependency on the classpath.

## Micrometer Integration

The `ratchet-micrometer` module provides a Micrometer adapter that publishes job metrics to any Micrometer-supported backend (Prometheus, Datadog, CloudWatch, New Relic, etc.).

### Adding the Dependency

```xml
<dependency>
    <groupId>run.ratchet</groupId>
    <artifactId>ratchet-micrometer</artifactId>
    <version>0.7.0</version>
</dependency>
```

The module uses `@Alternative @Priority(1000)` on the `MicrometerMetricsCollector` bean, which automatically overrides the default `NoOpMetricsCollector` when present on the classpath. The module also provides a fallback `SimpleMeterRegistry`, so the adapter works without further configuration. Produce your own `MeterRegistry` when you want a real backend such as Prometheus or Datadog.

### Providing a MeterRegistry

The `MicrometerMetricsCollector` injects a `MeterRegistry` via CDI. Override the fallback registry in your application when you want a specific backend:

```java
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

@ApplicationScoped
public class MetricsProducer {

    @Produces
    @Alternative
    @Priority(2000)
    @Singleton // @Singleton avoids a Weld proxy on the abstract MeterRegistry (WELD-001435)
    public MeterRegistry meterRegistry() {
        return new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    }
}
```

### Published Metrics

The Micrometer adapter publishes the following meters:

| Metric Name | Type | Tags | Description |
|-------------|------|------|-------------|
| `ratchet.logs.lost` | Counter | `reason` | Unsaved lines. The writer retries once per 250 ms tick. After two non-transient failures it tries each line separately. Reasons are `full` (line or text limit), `capture` (snapshot failed), `store` (transient failure for 60 seconds or a line failed on the third attempt), `missing` (job gone) and `shutdown` (unconfirmed at shutdown). |
| `ratchet.jobs.started` | Counter | `type`, `priority` | Job execution attempts started |
| `ratchet.batch.size` | Distribution summary | — | Children in each finished batch |
| `ratchet.batch.succeeded` | Counter | — | Successful children in finished batches |
| `ratchet.batch.failed` | Counter | — | Failed children in finished batches |
| `ratchet.batch.elapsed` | Timer | — | Elapsed time of each finished batch |
| `ratchet.batch.child.run` | Timer | — | Combined run time of the children in each finished batch |
| `ratchet.jobs.completed` | Counter | `type` | Job execution attempts completed successfully, plus one for each [successful batch](#batch-samples) |
| `ratchet.jobs.failed` | Counter | `type`, `family` | Failed attempts, classified as `TRANSIENT`, `TIMEOUT`, `VALIDATION`, `BUSINESS`, or `UNKNOWN` |
| `ratchet.jobs.duration` | Timer | `type` | Wall-clock duration of successful attempts, and of each [successful batch](#batch-samples) |
| `ratchet.jobs.target_missing` | Counter | `type` | Claims this node gave up because it does not have the class, method, callback or workflow condition of the job, and scans that left a finished batch open for the same reason. Counted before the job is written back, so it includes a write that is refused because another node already has the job |
| `ratchet.store.final.state.lost` | Counter | `kind` | Failed final saves of a `checkpoint` or `progress` report. Claim fence rejections do not count. Check the warning for the job ID and cause. |
| `ratchet.store.finalization.retries` | Counter | `type` | Store, key or workflow failures during the quick tries of a success write |
| `ratchet.store.finalization.minimal_success` | Counter | `type` | Jobs that succeeded with a marker in place of the result, because the database refused the result value |
| `ratchet.store.finalization.stuck` | Counter | `type` | Jobs whose body succeeded, but for which Ratchet failed twice to prepare the result, or could not confirm the success write after the quick tries. The worker keeps trying, without rerunning the body, until the write is confirmed, the claim is gone or the node stops. A job can count once for each of the two |
| `ratchet.store.claim.transient_failures` | Counter | `execution_type` | Transient store conflicts on the claim path |
| `ratchet.poller.claimed.jobs` | Counter | `execution_type` | Number of jobs claimed, incremented by the claimed batch size |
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
| `ratchet.poller.claiming.stopped` | Gauge | — | `1` when an engine memory failure has stopped new claims until restart, otherwise `0` |
| `ratchet.poller.breaker.state` | Gauge | `breaker` | Poller claim-breaker state: `0` closed/unknown, `1` half-open, `2` open |
| `ratchet.circuit.breaker.state` | Gauge | `service`, `profile` | Application circuit-breaker state: `0` closed/unknown, `1` half-open, `2` open |
| `ratchet.queue.jobs` | Gauge | `status` | Current jobs by status: `PENDING`, `RUNNING`, `WAITING`, `PAUSED`, `FAILED`, `SUCCEEDED`, `CANCELED` |
| `ratchet.queue.ready` | Gauge | — | Pending jobs that are due and wait for a worker. The parent job of an open batch does not count; its due children do. |
| `ratchet.queue.stuck` | Gauge | — | Running jobs whose pickup timestamp is more than five minutes old |
| `ratchet.queue.pending.type` | Gauge | `type` | Pending jobs by job type; zero when a type has no pending jobs |
| `ratchet.queue.pending.priority` | Gauge | `priority` | Pending jobs by priority; zero when a priority has no pending jobs |
| `ratchet.queue.wait.p95` | Gauge | — | 95th percentile of the [queue wait](#queue-wait), in milliseconds, for jobs that succeeded in the last hour and have a recorded wait; zero when there are none |
| `ratchet.queue.oldest.pending.age` | Gauge | — | Seconds since the scheduled run time of the oldest job in `ratchet.queue.ready`; zero when there is none |
| `ratchet.encryption.integrity.violations` | Counter | `surface` | A row marked as encrypted contained unframed plaintext. The read succeeds, but this signals a downgrade, lagging writer, or bug. |
| `ratchet.encryption.envelope.version_skew` | Counter | `version_gap` | A job or a recurring schedule used a newer envelope than this node can read. `next` is one version ahead, `multiple_versions_ahead` is more than one, and `not_newer` flags an unexpected callback. Ratchet releases valid newer jobs for an upgraded peer and leaves recurring schedules for it. It counts such a schedule again each time a poll looks at it. A persistent rate identifies a lagging node. |

`MicrometerQueueHealthMetrics` registers queue-health gauges when the scheduler starts and removes them when it stops. Values come from several aggregate store queries through `JobQueryService.getQueueHealth()` and are cached for 15 seconds per node. Values are zero when the store lacks the `JobAnalyticsStore` capability. A failed refresh keeps the previous snapshot and waits 15 seconds before retrying; values are `NaN` until the first successful fetch. The oldest pending age is calculated at each read.

Each batch has a parent job that no worker ever runs. It is `PENDING` while the batch is open and not paused. `ratchet.queue.jobs`, `ratchet.queue.pending.type` and `ratchet.queue.pending.priority` count it as pending. `ratchet.queue.ready` and `ratchet.queue.oldest.pending.age` leave it out, so a batch adds only its items that wait for a worker.

To disable these gauges and their queries, add this filter before the scheduler starts:

```java
registry.config().meterFilter(
    MeterFilter.deny(id -> id.getName().startsWith("ratchet.queue")));
```

#### Queue Wait

The queue wait of a job is the time from when it was last due to when its run started. It includes the time that a claimed job waits for a free worker thread. After a retry, only the last run counts, without the back-off before it. A job that waits for a signal becomes due when the signal arrives, or at its scheduled time if that is later. Batch parents and jobs that fail or are canceled have no queue wait.

In three cases the value can be higher than the real wait, because the job keeps its first due time. These are a job that was paused after it was due, a job that ran again after its node stopped, and a job that waited for a resource permit. The time spent paused, in the lost run or waiting for the permit can then count as queue wait.

The gauge covers only jobs that have succeeded. If no job succeeds for an hour, it falls to zero. To see jobs that are still waiting, use `ratchet.queue.ready` and `ratchet.queue.oldest.pending.age`.

#### Batch Samples

After a successful or failed batch commits, `MetricsCollector.batchCompleted` receives its size,
success and failure counts, elapsed milliseconds and combined child run time in milliseconds.
Cancelled batches produce no sample. Each child contributes only its final attempt, including
a failure or hard timeout. Orphan recovery, signal timeouts and cancelled children contribute zero.

Divide combined child run time by elapsed time when elapsed time is positive. The result is the
average number of children running at once, counting only each child's final attempt.
For example, 12 seconds of final attempts in a batch that took 4 seconds gives an average of 3.

A successful batch adds one sample of its own to `ratchet.jobs.completed` and `ratchet.jobs.duration`. The sample uses `type=BATCH`, the same as the items in the batch. Its duration is the time from creating the batch to its completion. That includes time in the queue, retries and pauses, so it is often much longer than the time for one item. An empty batch records 0. A failed batch adds no sample to these two job meters.

A batch does not run itself, so it never adds to `ratchet.jobs.started`. Do not subtract `ratchet.jobs.completed` from `ratchet.jobs.started` to count running jobs.

#### Tag Values

The `type` tag corresponds to `JobType` enum values:

- `SINGLE` -- One-shot background task executed once and not rescheduled
- `RECURRING` -- Cron-scheduled or interval-based jobs
- `BATCH` -- Batch-processing job comprising multiple child items
- `CHAIN` -- A sequenced chain of tasks executed in order
- `WORKFLOW` -- Workflow-driven execution with conditional branches or join semantics
- `SYSTEM` -- Scheduler-managed system work, not user-creatable

The `priority` tag corresponds to `JobPriority` enum values (`LOWEST`, `LOW`, `NORMAL`, `HIGH`, `CRITICAL`).

String-valued tags pass through `MicrometerMetricTagPolicy`. Framework-defined bounded values are retained; blank values become `UNKNOWN`, and unrecognized values become `OTHER`. Protected-surface values are derived from the `ProtectedSurface` enum, so adding a framework surface automatically updates the default policy. Application signal keys are unbounded and therefore collapse to `OTHER` by default. If you deliberately want selected signal keys or extension values as dimensions, provide a policy that allowlists them and account for the extra time series.

### Prometheus Scrape Endpoint Example

With the Prometheus registry, expose a scrape endpoint in your Jakarta REST application:

```java
import io.micrometer.prometheus.PrometheusMeterRegistry;
import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;

@Path("/metrics")
public class MetricsEndpoint {

    @Inject
    private PrometheusMeterRegistry registry;

    @GET
    @Produces("text/plain")
    public String scrape() {
        return registry.scrape();
    }
}
```

### Grafana Dashboard Queries

Common PromQL queries for a Ratchet monitoring dashboard:

```text
# Job throughput (started per second)
rate(ratchet_jobs_started_total[5m])

# Success rate
(sum(rate(ratchet_jobs_completed_total[5m])) or vector(0))
  / ((sum(rate(ratchet_jobs_completed_total[5m])) or vector(0))
    + (sum(rate(ratchet_jobs_failed_total[5m])) or vector(0)))

# Failure rate by exception family
sum by (family) (rate(ratchet_jobs_failed_total[5m]))

# P95 execution time
histogram_quantile(0.95, rate(ratchet_jobs_duration_seconds_bucket[5m]))

# Jobs in flight (every node reports the same cluster-wide count)
max(ratchet_queue_jobs{status="RUNNING"})
```

## Implementing a Custom MetricsCollector

For monitoring systems without Micrometer support, or when you need custom metric shapes, implement the SPI directly. The abbreviated examples below deliberately export only the three basic job outcomes. They are partial collectors, not replacements for the full operational surface listed above. For production parity, handle every callback or delegate the callbacks you do not customize to another complete collector.

### MicroProfile Metrics Example

```java
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobType;
import run.ratchet.spi.ExceptionFamily;
import run.ratchet.spi.NoOpMetricsCollector;
import org.eclipse.microprofile.metrics.Counter;
import org.eclipse.microprofile.metrics.MetricRegistry;
import org.eclipse.microprofile.metrics.Timer;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;
import java.time.Duration;

@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class MicroProfileMetricsCollector extends NoOpMetricsCollector {

    @Inject
    private MetricRegistry registry;

    @Override
    public void jobStarted(UUID jobId, JobType type, JobPriority priority) {
        Counter counter = registry.counter("ratchet_jobs_started",
            new org.eclipse.microprofile.metrics.Tag("type", type.name()),
            new org.eclipse.microprofile.metrics.Tag("priority", priority.name()));
        counter.inc();
    }

    @Override
    public void jobCompleted(UUID jobId, JobType type, long executionTimeMs) {
        Counter counter = registry.counter("ratchet_jobs_completed",
            new org.eclipse.microprofile.metrics.Tag("type", type.name()));
        counter.inc();

        Timer timer = registry.timer("ratchet_jobs_duration",
            new org.eclipse.microprofile.metrics.Tag("type", type.name()));
        timer.update(Duration.ofMillis(executionTimeMs));
    }

    @Override
    public void jobFailed(UUID jobId, JobType type, Throwable cause, int attempt) {
        Counter counter = registry.counter("ratchet_jobs_failed",
            new org.eclipse.microprofile.metrics.Tag("type", type.name()),
            new org.eclipse.microprofile.metrics.Tag("family",
                ExceptionFamily.classify(cause).name()));
        counter.inc();
    }
}
```

### Logging-Based Metrics

For simpler deployments where structured logs feed into a log aggregation system:

```java
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobType;
import run.ratchet.spi.NoOpMetricsCollector;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.interceptor.Interceptor;
import java.util.logging.Logger;

@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class LoggingMetricsCollector extends NoOpMetricsCollector {

    private static final Logger log = Logger.getLogger("ratchet.metrics");

    @Override
    public void jobStarted(UUID jobId, JobType type, JobPriority priority) {
        log.info(String.format(
            "metric=job.started job_id=%s type=%s priority=%s",
            jobId, type, priority));
    }

    @Override
    public void jobCompleted(UUID jobId, JobType type, long executionTimeMs) {
        log.info(String.format(
            "metric=job.completed job_id=%s type=%s duration_ms=%d",
            jobId, type, executionTimeMs));
    }

    @Override
    public void jobFailed(UUID jobId, JobType type, Throwable cause, int attempt) {
        log.warning(String.format(
            "metric=job.failed job_id=%s type=%s exception=%s attempt=%d",
            jobId, type, cause.getClass().getSimpleName(), attempt));
    }
}
```

## Alerting Recommendations

Use the metrics to set up alerts for common operational issues:

| Condition | Suggested Alert |
|-----------|----------------|
| Failure rate > 10% over 5 minutes | Warning: elevated job failure rate |
| Failure rate > 50% over 5 minutes | Critical: job processing is degraded |
| P95 execution time > 2x baseline | Warning: job execution slowdown |
| No jobs started in 15 minutes (when expected) | Critical: scheduler may be stalled |
| `ratchet.jobs.failed` with a specific `family` tag spikes | Investigate the failing exception family |
| `ratchet.store.finalization.stuck` is non-zero | Check the logged cause: a store that is down or read-only, a row that the store refuses, key availability or envelope versions |
| `ratchet.poller.claiming.stopped` is `1` | Investigate memory usage and restart the affected node |
| `ratchet.poller.breaker.state` remains `2` | Investigate store availability and claim latency |
| `ratchet.encryption.integrity.violations` is non-zero | Investigate an encryption downgrade or un-upgraded writer |
| `ratchet.encryption.envelope.version_skew` persists after a rollout | Find and upgrade the lagging node |
| `ratchet.jobs.target_missing` rises after a rollout | Find the node with the old application version, or the job whose class was removed |
| `ratchet.recurring.skipped` keeps rising | Find the recurring job whose runs take longer than the time between its fire times, or whose run is paused |

## Best practices

### Use tags, not metric names, for dimensionality

Prefer `ratchet.jobs.started{type=SINGLE}` over `ratchet.single_jobs.started`. Tags allow flexible aggregation and filtering in dashboards without multiplying metric names.

### Keep exception tags bounded

The Micrometer adapter classifies failures into the `ExceptionFamily` enum (`TRANSIENT`, `TIMEOUT`, `VALIDATION`, `BUSINESS`, `UNKNOWN`) for the `family` tag, so cardinality stays fixed. A custom collector that tags by exception class name can produce high-cardinality metrics if your application throws many dynamically-generated exception types. Normalize exception names in that case.

### Monitor finalization fallbacks

Alert on `ratchet.store.finalization.stuck`. The counter goes up when a job starts to wait and does not go down when its write lands. Track `ratchet.store.finalization.retries` for signs of store or workflow failures, and `ratchet.store.finalization.minimal_success` for jobs whose result was lost.

### Set baselines before alerting

Run Ratchet for a few days with metrics collection enabled to establish baseline throughput, failure rates, and execution times. Set alert thresholds relative to those baselines rather than using fixed absolute values.
