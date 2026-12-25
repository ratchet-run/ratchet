---
title: Configuration reference
description: Complete property and environment-variable reference generated from Ratchet's typed configuration catalog
---

# Configuration reference

This page lists every fixed key read by `RatchetOptionsFactory.fromEnvironment()`. The factory checks caller-supplied `RatchetConfigSource` instances first, then MicroProfile Config, then environment variables, and finally the compiled default shown below. If you build `RatchetOptions` programmatically, these names are not read.

The table is checked against `RatchetConfigKeys` during the website build. Adding, removing, or renaming a fixed key fails the documentation check until this reference is regenerated with `npm run docs:sync-config-reference`.

This build exposes **77 fixed keys**.

<!-- CONFIG_REFERENCE_START -->

| Property | Environment variable | Default | Catalog key |
|---|---|---|---|
| `ratchet.poller.batch-size` | `RATCHET_POLLER_BATCH_SIZE` | `50` | `POLLER_BATCH_SIZE` |
| `ratchet.poller.burst-delay-ms` | `RATCHET_POLLER_BURST_DELAY_MS` | `500` | `POLLER_BURST_DELAY_MS` |
| `ratchet.poller.min-delay-ms` | `RATCHET_POLLER_MIN_DELAY_MS` | `2000` | `POLLER_MIN_DELAY_MS` |
| `ratchet.poller.max-delay-ms` | `RATCHET_POLLER_MAX_DELAY_MS` | `10000` | `POLLER_MAX_DELAY_MS` |
| `ratchet.poller.deep-idle-delay-ms` | `RATCHET_POLLER_DEEP_IDLE_DELAY_MS` | `30000` | `POLLER_DEEP_IDLE_DELAY_MS` |
| `ratchet.poller.deep-idle-threshold-ms` | `RATCHET_POLLER_DEEP_IDLE_THRESHOLD_MS` | `60000` | `POLLER_DEEP_IDLE_THRESHOLD_MS` |
| `ratchet.poller.idle-threshold` | `RATCHET_POLLER_IDLE_THRESHOLD` | `3` | `POLLER_IDLE_THRESHOLD` |
| `ratchet.poller.claim-headroom-factor` | `RATCHET_POLLER_CLAIM_HEADROOM_FACTOR` | `0` | `POLLER_CLAIM_HEADROOM_FACTOR` |
| `ratchet.worker.default-threading-mode` | `RATCHET_WORKER_DEFAULT_THREADING_MODE` | `PLATFORM` | `WORKER_DEFAULT_THREADING_MODE` |
| `ratchet.worker.job-executor-jndi` | `RATCHET_WORKER_JOB_EXECUTOR_JNDI` | `java:comp/DefaultManagedExecutorService` | `WORKER_JOB_EXECUTOR_JNDI` |
| `ratchet.worker.scheduled-executor-jndi` | `RATCHET_WORKER_SCHEDULED_EXECUTOR_JNDI` | `java:comp/DefaultManagedScheduledExecutorService` | `WORKER_SCHEDULED_EXECUTOR_JNDI` |
| `ratchet.worker.thread-factory-jndi` | `RATCHET_WORKER_THREAD_FACTORY_JNDI` | `java:comp/DefaultManagedThreadFactory` | `WORKER_THREAD_FACTORY_JNDI` |
| `ratchet.worker.release-threads` | `RATCHET_WORKER_RELEASE_THREADS` | `2` | `WORKER_RELEASE_THREADS` |
| `ratchet.worker.virtual-executor-jndi` | `RATCHET_WORKER_VIRTUAL_EXECUTOR_JNDI` | `(empty string)` | `WORKER_VIRTUAL_EXECUTOR_JNDI` |
| `ratchet.worker.virtual-counter-accounting` | `RATCHET_WORKER_VIRTUAL_COUNTER_ACCOUNTING` | `false` | `WORKER_VIRTUAL_COUNTER_ACCOUNTING` |
| `ratchet.execution.max-continuations` | `RATCHET_EXECUTION_MAX_CONTINUATIONS` | `1000` | `MAX_CONTINUATIONS` |
| `ratchet.execution.missing-target-grace-seconds` | `RATCHET_EXECUTION_MISSING_TARGET_GRACE_SECONDS` | `3600` | `MISSING_TARGET_GRACE_SECONDS` |
| `ratchet.execution.progress-flush-interval-ms` | `RATCHET_EXECUTION_PROGRESS_FLUSH_INTERVAL_MS` | `10000` | `PROGRESS_FLUSH_INTERVAL_MS` |
| `ratchet.execution.checkpoint-flush-interval-ms` | `RATCHET_EXECUTION_CHECKPOINT_FLUSH_INTERVAL_MS` | `1000` | `CHECKPOINT_FLUSH_INTERVAL_MS` |
| `ratchet.thread-pool.queue-size` | `RATCHET_THREAD_POOL_QUEUE_SIZE` | `100` | `THREAD_POOL_QUEUE_SIZE` |
| `ratchet.thread-pool.size.single` | `RATCHET_THREAD_POOL_SIZE_SINGLE` | `20` | `THREAD_POOL_SIZE_SINGLE` |
| `ratchet.thread-pool.size.recurring` | `RATCHET_THREAD_POOL_SIZE_RECURRING` | `5` | `THREAD_POOL_SIZE_RECURRING` |
| `ratchet.thread-pool.size.batch-child` | `RATCHET_THREAD_POOL_SIZE_BATCH_CHILD` | `30` | `THREAD_POOL_SIZE_BATCH_CHILD` |
| `ratchet.thread-pool.size.batch-parent` | `RATCHET_THREAD_POOL_SIZE_BATCH_PARENT` | `2` | `THREAD_POOL_SIZE_BATCH_PARENT` |
| `ratchet.thread-pool.size.chain-step` | `RATCHET_THREAD_POOL_SIZE_CHAIN` | `10` | `THREAD_POOL_SIZE_CHAIN` |
| `ratchet.thread-pool.size.workflow-branch` | `RATCHET_THREAD_POOL_SIZE_WORKFLOW_BRANCH` | `10` | `THREAD_POOL_SIZE_WORKFLOW_BRANCH` |
| `ratchet.thread-pool.size.workflow-join` | `RATCHET_THREAD_POOL_SIZE_WORKFLOW_JOIN` | `10` | `THREAD_POOL_SIZE_WORKFLOW_JOIN` |
| `ratchet.node.id` | `RATCHET_NODE_ID` | `(empty string)` | `NODE_ID` |
| `ratchet.node.heartbeat-interval-seconds` | `RATCHET_NODE_HEARTBEAT_INTERVAL_SECONDS` | `10` | `NODE_HEARTBEAT_INTERVAL_SECONDS` |
| `ratchet.node.max-crash-redeliveries` | `RATCHET_NODE_MAX_CRASH_REDELIVERIES` | `3` | `NODE_MAX_CRASH_REDELIVERIES` |
| `ratchet.node.orphan-grace-seconds` | `RATCHET_NODE_ORPHAN_GRACE_SECONDS` | `60` | `NODE_ORPHAN_GRACE_SECONDS` |
| `ratchet.node.orphan-scan-interval-seconds` | `RATCHET_NODE_ORPHAN_SCAN_INTERVAL_SECONDS` | `300` | `ORPHAN_SCAN_INTERVAL_SECONDS` |
| `ratchet.node.orphan-recovery-lease-ttl-seconds` | `RATCHET_NODE_ORPHAN_RECOVERY_LEASE_TTL_SECONDS` | `30` | `ORPHAN_RECOVERY_LEASE_TTL_SECONDS` |
| `ratchet.node.dynamic-heartbeat-enabled` | `RATCHET_DYNAMIC_HEARTBEAT_ENABLED` | `true` | `DYNAMIC_HEARTBEAT_ENABLED` |
| `ratchet.recurring.batch-limit` | `RATCHET_RECURRING_BATCH_LIMIT` | `20` | `RECURRING_BATCH_LIMIT` |
| `ratchet.recurring.poll-ms` | `RATCHET_RECURRING_POLL_MS` | `1000` | `RECURRING_POLL_MS` |
| `ratchet.recurring.max-poll-ms` | `RATCHET_RECURRING_MAX_POLL_MS` | `60000` | `RECURRING_MAX_POLL_MS` |
| `ratchet.recurring.delete-undeclared-on-startup` | `RATCHET_RECURRING_DELETE_UNDECLARED_ON_STARTUP` | `false` | `RECURRING_DELETE_UNDECLARED_ON_STARTUP` |
| `ratchet.recurring.convergence-window-seconds` | `RATCHET_RECURRING_CONVERGENCE_WINDOW_SECONDS` | `0` | `RECURRING_CONVERGENCE_WINDOW_SECONDS` |
| `ratchet.recurring.lease-ttl-seconds` | `RATCHET_RECURRING_LEASE_TTL_SECONDS` | `300` | `RECURRING_LEASE_TTL_SECONDS` |
| `ratchet.retry-buffer.drain-interval-ms` | `RATCHET_RETRY_BUFFER_DRAIN_INTERVAL_MS` | `1000` | `RETRY_BUFFER_DRAIN_INTERVAL_MS` |
| `ratchet.lifecycle.shutdown-timeout` | `RATCHET_LIFECYCLE_SHUTDOWN_TIMEOUT` | `PT30S` | `SHUTDOWN_TIMEOUT` |
| `ratchet.timeout.soft-timeout-percent` | `RATCHET_SOFT_TIMEOUT_PERCENT` | `80` | `SOFT_TIMEOUT_PERCENT` |
| `ratchet.timeout.default-sla-seconds` | `RATCHET_WORKER_DEFAULT_SLA` | `1800` | `WORKER_DEFAULT_SLA` |
| `ratchet.timeout.signal-timeout-batch-size` | `RATCHET_SIGNAL_TIMEOUT_BATCH_SIZE` | `500` | `SIGNAL_TIMEOUT_BATCH_SIZE` |
| `ratchet.timeout.cancellation-grace-seconds` | `RATCHET_CANCELLATION_GRACE_SECONDS` | `0` | `CANCELLATION_GRACE_SECONDS` |
| `ratchet.timeout.signal-timeout-lease-ttl-seconds` | `RATCHET_SIGNAL_TIMEOUT_LEASE_TTL_SECONDS` | `120` | `SIGNAL_TIMEOUT_LEASE_TTL_SECONDS` |
| `ratchet.batch.max-partitions` | `RATCHET_BATCH_MAX_PARTITIONS` | `10000` | `BATCH_MAX_PARTITIONS` |
| `ratchet.batch.partition-grace` | `RATCHET_BATCH_PARTITION_GRACE` | `PT30M` | `BATCH_PARTITION_GRACE` |
| `ratchet.batch.fold-timeout` | `RATCHET_BATCH_FOLD_TIMEOUT` | `PT5M` | `BATCH_FOLD_TIMEOUT` |
| `ratchet.batch.recovery-interval-seconds` | `RATCHET_BATCH_RECOVERY_INTERVAL_SECONDS` | `900` | `BATCH_RECOVERY_INTERVAL_SECONDS` |
| `ratchet.batch.recovery-lease-ttl-seconds` | `RATCHET_BATCH_RECOVERY_LEASE_TTL_SECONDS` | `900` | `BATCH_RECOVERY_LEASE_TTL_SECONDS` |
| `ratchet.events.durable` | `RATCHET_EVENTS_DURABLE` | `false` | `EVENTS_DURABLE` |
| `ratchet.dlq.purge-enabled` | `RATCHET_DLQ_PURGE_ENABLED` | `true` | `DLQ_PURGE_ENABLED` |
| `ratchet.dlq.purge-cron` | `RATCHET_DLQ_PURGE_CRON` | `0 0 2 * * ?` | `DLQ_PURGE_CRON` |
| `ratchet.dlq.purge-days` | `RATCHET_DLQ_PURGE_DAYS` | `90` | `DLQ_PURGE_DAYS` |
| `ratchet.jobs.archive-enabled` | `RATCHET_JOB_ARCHIVE_ENABLED` | `true` | `JOB_ARCHIVE_ENABLED` |
| `ratchet.jobs.archive-cron` | `RATCHET_JOB_ARCHIVE_CRON` | `0 0 1 * * ?` | `JOB_ARCHIVE_CRON` |
| `ratchet.jobs.retention-days` | `RATCHET_JOB_RETENTION_DAYS` | `90` | `JOB_RETENTION_DAYS` |
| `ratchet.jobs.archive-batch-size` | `RATCHET_JOB_ARCHIVE_BATCH_SIZE` | `1000` | `JOB_ARCHIVE_BATCH_SIZE` |
| `ratchet.logs.save-enabled` | `RATCHET_LOG_SAVE_ENABLED` | `false` | `LOG_SAVE_ENABLED` |
| `ratchet.logs.min-level` | `RATCHET_LOG_MIN_LEVEL` | `INFO` | `LOG_MIN_LEVEL` |
| `ratchet.logs.purge-enabled` | `RATCHET_LOG_PURGE_ENABLED` | `true` | `LOG_PURGE_ENABLED` |
| `ratchet.logs.purge-cron` | `RATCHET_LOG_PURGE_CRON` | `0 30 2 * * ?` | `LOG_PURGE_CRON` |
| `ratchet.logs.retention-days` | `RATCHET_LOG_RETENTION_DAYS` | `30` | `LOG_RETENTION_DAYS` |
| `ratchet.schema.auto-migrate` | `RATCHET_SCHEMA_AUTO_MIGRATE` | `false` | `SCHEMA_AUTO_MIGRATE` |
| `ratchet.schema.migration-dialect` | `RATCHET_SCHEMA_MIGRATION_DIALECT` | `(empty string)` | `SCHEMA_MIGRATION_DIALECT` |
| `ratchet.schema.migration-prefix` | `RATCHET_SCHEMA_MIGRATION_PREFIX` | `(empty string)` | `SCHEMA_MIGRATION_PREFIX` |
| `ratchet.payload.max-payload-kb` | `RATCHET_MAX_PAYLOAD_KB` | `100` | `MAX_PAYLOAD_KB` |
| `ratchet.jobs.max-result-bytes` | `RATCHET_JOB_RESULT_MAX_BYTES` | `65536` | `MAX_RESULT_BYTES` |
| `ratchet.allow-empty-class-policy` | `RATCHET_ALLOW_EMPTY_CLASS_POLICY` | `false` | `ALLOW_EMPTY_CLASS_POLICY` |
| `ratchet.security.redact-emails` | `RATCHET_REDACT_EMAILS` | `true` | `REDACT_EMAILS` |
| `ratchet.security.mask-payloads` | `RATCHET_MASK_PAYLOADS` | `false` | `MASK_PAYLOADS` |
| `ratchet.isolation-check` | `RATCHET_ISOLATION_CHECK_MODE` | `FAIL` | `ISOLATION_CHECK_MODE` |
| `ratchet.priority-boost-interval-minutes` | `RATCHET_PRIORITY_BOOST_INTERVAL_MINUTES` | `15` | `PRIORITY_BOOST_INTERVAL_MINUTES` |
| `ratchet.mariadb.snapshot-isolation-hint` | `RATCHET_MARIADB_SNAPSHOT_ISOLATION_HINT` | `true` | `MARIADB_SNAPSHOT_ISOLATION_HINT` |
| `ratchet.circuit-breaker.enabled` | `RATCHET_CIRCUIT_BREAKER_ENABLED` | `true` | `CIRCUIT_BREAKER_ENABLED` |

<!-- CONFIG_REFERENCE_END -->

The crash redelivery limit has a minimum of 0. Zero fails a job after its first node crash.
Graceful shutdown releases do not consume this budget.

`ratchet.node.orphan-grace-seconds` must be at least three times
`ratchet.node.heartbeat-interval-seconds`. Ratchet does not start with a shorter grace period, so
raise both together.

## Release pool size

`ratchet.worker.release-threads` sets how many threads the release pool has. The default is `2`
and the minimum is `1`; a configured value below 1 falls back to the default.
Set `RATCHET_WORKER_RELEASE_THREADS` to change it through the environment.
The pool runs release retries, hard-timeout outcome writes and state flushes. Each thread can hold
a database connection, and the heartbeat writes through the same datasource. Size the connection
pool for the release threads plus the heartbeat; if release writes hold every connection, the
heartbeat waits and other nodes may judge this node stale. Each kind of release write runs on up
to this many threads at once, so a store call that hangs holds one thread while the rest of its
kind continues on the others. With one thread, a single stuck store call stalls every write on
the pool. The retry tick's one-second budget cannot cut
short a store call that hangs.

## Checkpoint flush interval

`ratchet.execution.checkpoint-flush-interval-ms` sets the delay in milliseconds before
Ratchet flushes committed checkpoints. It must be positive. The default is `1000`.
Set `RATCHET_EXECUTION_CHECKPOINT_FLUSH_INTERVAL_MS` to change it through the environment.
Ratchet coalesces writes for each job. The worker can retry a final save twice on
transient store failures. An interrupted worker or the watchdog tries once without waiting.
Shutdown tries the checkpoint once and skips progress.
A crash or hard interrupt can lose up to one interval of checkpoints. An idle node
schedules no flush and makes no checkpoint queries.

## Dynamic key families

Three families are created from an execution type or circuit-breaker profile rather than declared as fixed catalog fields:

| Purpose | Property pattern | Environment-variable pattern |
|---|---|---|
| Virtual-thread backpressure | `ratchet.virtual-thread-limit.<execution-type>` | `RATCHET_VIRTUAL_THREAD_LIMIT_<EXECUTION_TYPE>` |
| Per-minute rate limit | `ratchet.rate-limit-per-minute.<execution-type>` | `RATCHET_RATE_LIMIT_PER_MINUTE_<EXECUTION_TYPE>` |
| Circuit-breaker profiles | `ratchet.circuit-breaker.<profile>.<setting>` | `RATCHET_CB_<PROFILE>_<SETTING>` |

Circuit-breaker settings are `failure-rate`, `window-size`, `wait-ms`, `half-open-calls`, and `minimum-calls`. Their defaults come from the selected profile rather than the fixed catalog.

## Invalid values

Values are trimmed and parsed through the typed catalog. An invalid value emits one warning and falls back to the default instead of being silently accepted. The exception is `ratchet.logs.min-level`: an unknown level prevents startup. The [configuration guide](/getting-started/configuration) describes the corresponding builder options and CDI setup.

`ratchet.execution.progress-flush-interval-ms` sets the delay before Ratchet saves
reported progress. Its environment variable is `RATCHET_EXECUTION_PROGRESS_FLUSH_INTERVAL_MS`.
The default is `10000` ms and the minimum is `1`. Invalid configured values use the
default. Ratchet coalesces reports and saves the latest value once per interval,
plus once before completion or retry. An idle node or a job that never reports makes
no progress writes. Shutdown skips pending progress because running jobs will restart.

### Missing job code

`ratchet.execution.missing-target-grace-seconds` (`RATCHET_EXECUTION_MISSING_TARGET_GRACE_SECONDS`)
sets how long a job waits for a node that has its class, method, callback or workflow condition. The time starts when a
node first finds the code missing and is measured by the database clock. The default is `3600`. With
`0`, Ratchet never gives such a job back: a job whose class or method is missing fails on the first
node that claims it, a job with a missing callback runs and only the callback fails, and a job or batch with a
missing workflow condition completes, but its [route can stay undecided](../concepts/workflows.md#when-a-condition-cannot-be-loaded). Negative and
invalid values fall back to the default. Use the same value on every node, because the node that
claims the job applies its own value. The limit is checked when a node claims the job, so the job can
fail a little later than the limit. For a batch it is checked at each batch recovery scan. See [Deploy new job classes](./rolling-upgrades.md#deploy-new-job-classes).

The same limit applies to a job whose stored data the node cannot decode, for example because the JSON is
damaged. Both cases share one stored time. With `0`, such a job fails at its first claim. See
[Stored data of a job cannot be read](../troubleshooting/common-issues.md#stored-data-of-a-job-cannot-be-read).

Encrypted data that cannot be read when a node loads the job does not use the limit. A value that cannot be
decrypted, for example because its key was removed, fails the job at its first claim. A value in a newer
encryption format, or one that needs the key service while it is away, is given back with no time limit. See
[Failure behavior](../advanced/payload-encryption.md#failure-behavior).

### Cleanup of recurring schedules

`ratchet.recurring.delete-undeclared-on-startup` (`RATCHET_RECURRING_DELETE_UNDECLARED_ON_STARTUP`)
decides what happens to the stored schedule of an `@Recurring` method that this node's code does not
declare or has disabled. With `false`, the default, the schedule stays stored and does not fire on this node. With
`true`, the node cancels and archives it at startup. A schedule whose method exists but could not be
registered is never deleted, and neither are schedules from the programmatic API.

Leave this off when nodes with different code share a store, for example during a rolling deployment or
when several applications use one database. A node deletes everything that its own code does not declare,
also when a newer node has just stored it.

`ratchet.recurring.convergence-window-seconds` has an effect only when the cleanup is on. The cleanup
then spares schedules that were created in that many seconds before the node started. See
[Removing an `@Recurring` method](../concepts/scheduling.md#removing-an-recurring-method).

### Continuation budget

`ratchet.execution.max-continuations` (`RATCHET_EXECUTION_MAX_CONTINUATIONS`) limits
continuations across the life of a job, including retries. The default is `1000`, the
minimum is `1`, and invalid configured values fall back to the default. There is no
per-job override. Reaching the limit fails the job and makes a best-effort counter reset
for manual retry. See [Continuation](../api-reference/job-context.md#continuation) for
transaction, watchdog and upper-bound counting semantics.
