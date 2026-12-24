---
sidebar_position: 10
title: Persistence
description: Entity/document model, JobStore SPI composition, UUIDv7 identifiers, and constraint detection
---

# Persistence

Ratchet persists all job state in the selected store backend. SQL stores use JPA entities and DDL-backed tables; the MongoDB store maps the same model to documents and collections. The shared persistence layer is built around a composable SPI interface, UUIDv7 identifiers, and dialect-specific constraint detection where the backend needs it.

## Job creation timestamps

The SQL stores persist job creation time to microsecond precision. For ordinary submissions
through the job builder, the store assigns that time. Direct callers of `JobCrudStore.create`
can read the stored time from the returned entity.

If a direct store caller sets `JobEntity.createdAt`, PostgreSQL and SQL Server retain the
supplied time at database precision. MySQL and Oracle assign the write time. These rules also
apply to rows written by `JobBulkStore.bulkInsert`. Date filters use the stored value.

## Whitespace in keys

Ratchet strips surrounding whitespace from node IDs, lock names and owners, execution targets and
signal keys supplied through the scheduler. A supplied key must contain at least one
non-whitespace character. An absent optional execution target still uses the default executor.
Business keys, idempotency keys, resource names and partition keys trim their input.

The incubating `run.ratchet.api.KeyRule` API exposes the normal form and declared width of each
key kind. `KeyRule.TAG` uses Java's `strip()` and root-locale lowercasing. Both `" GPU "` and
`"\u3000GPU\u3000"` normalize to `"gpu"`. The rule preserves distinct composed and decomposed
Unicode spellings. A new tag rejects ISO controls and can use at most 64 UTF-16 code units after
lowercasing. ASCII spaces alone keep the historical empty spelling. A Unicode-only spelling
that newly becomes empty must be replaced with a nonblank tag.

Business keys, idempotency keys, partition keys, resource names, configured node IDs, new lock
acquisitions and new signal waits also enforce their width in Java. For example,
`KeyRule.NODE_ID.maxLength()` returns 64 UTF-16 code units. The
[Oracle deployment guide](../deployment/oracle.md) describes Oracle's character set and column
width settings.

New signal waits reject ISO control characters (U+0000–U+001F and U+007F–U+009F), including
a tab or newline at either end. After stripping other surrounding Unicode whitespace, the key
can contain up to 255 UTF-16 code units. Each supplementary character counts as two units. To
deliver a signal to an older wait with a longer key or a control character, use its original key
with either broadcast overload, or deliver by job ID. `KeyRule.SIGNAL_KEY.normalizeForLookup`
accepts historical keys of any length and preserves embedded control characters. Use delivery by
job ID for a historical wait with stored surrounding whitespace.

The signal store SPI stores and compares signal keys verbatim. Direct SPI callers creating a
new wait should normalize its key with `KeyRule.SIGNAL_KEY.normalize`. To match a particular
stored key through the SPI, use the spelling returned by the store.

New node IDs also reject ISO control characters. Set a control-free ID before upgrading a
node whose configured ID contains one, including when a custom provider supplies the ID.
The new ID registers a separate node. Orphan recovery can read the old heartbeat, release
its holds and clean up that node when its grace period expires. In a rolling deployment,
listeners can still receive wakeups carrying an older node's encoded wire identity. As before,
a blank configuration property supplies no explicit ID and the default provider generates one.

New singleton lease and startup action names reject ISO control characters. The stored lock
name must fit in 128 UTF-16 code units. For startup actions, the eight units in the `startup:`
prefix count toward the limit. A leading U+3000 in the action name follows that prefix and
counts as part of the key. Held leases retain
their original names for renewal, owner-scoped release and cleanup. When releasing an older
startup lease, pass the original action name. The coordinator adds its usual `startup:` prefix.

The scheduler builders select `platform` or `virtual`. Integrations authoring target names with
`KeyRule.EXECUTION_TARGET.normalize` must supply a name without ISO control characters that fits in
64 UTF-16 code units after surrounding whitespace is stripped.
The store SPI accepts custom target names on job entities without invoking this rule.
For an existing target, `normalizeForLookup` accepts its historical spelling and width. Claims and
cluster wake-ups preserve embedded controls, so an older target can still be matched exactly.

### Check the stopped database before migration

Stop all writers, take a restorable backup and run the **0.6.0** check against that database
before running migrations. Use the application's runtime classpath with the 0.6.0 store and its
JDBC or MongoDB driver. The check only reads data. These commands also apply to externally
managed migrations.

For SQL, set `RATCHET_PREFLIGHT_JDBC_URL` to the Ratchet database and schema, and supply
`RATCHET_PREFLIGHT_USER` and `RATCHET_PREFLIGHT_PASSWORD` through your credential mechanism.
Pass `mysql`, `postgresql`, `sqlserver` or `oracle` as the last argument.

```sh
java -cp "$RATCHET_CLASSPATH" run.ratchet.store.migration.SqlStoredKeyCheck postgresql
```

For MongoDB, set `RATCHET_PREFLIGHT_MONGODB_URI` to a connection string naming the Ratchet
database and run the following command.

```sh
java -cp "$RATCHET_CLASSPATH" run.ratchet.store.mongodb.MongoStoredKeyCheck
```

On failure, the check samples up to 10 matching rows per table or collection and reports up to
20 distinct field values overall with their original and stripped spellings. Whitespace is printed
as Unicode escapes. Long values are abbreviated to their first and last 32 code points. Check
both spellings and all references with writers stopped. Two node IDs or lock names can refer to different owners even when stripping gives them
the same spelling. Decide which identity and references to preserve. For waiting signals, reconcile
the key with signal producers. For execution targets, reconcile the targets with worker
configuration. Use the database's exact comparison to select each original value, update dependent
references and primary keys consistently, and rerun the check until it passes. Keep a record of
deliberately renamed or combined identities with the backup. The check never rewrites a key.

Startup repeats the check after schema initialization and before registering recurring jobs,
writing a heartbeat or polling. A startup failure can therefore leave schema migrations applied.
On the first successful check the SQL stores update the `strip-stored-keys-v1` checkpoint in
`ratchet_upgrade_check`. Include the bundled table and pending checkpoint row when applying SQL
migrations externally, and give the worker role read and update access to this table. MongoDB
requires read and upsert access to `scheduler_store_migration` to record the checkpoint.
MongoDB checks the writable replica-set primary or uses a `mongos` router to read from shard
primaries. A directly connected secondary rejects the preflight. The check reads local data, then
verifies it at majority read concern in the same causally consistent session. The check uses the
configured MongoDB client timeout while waiting for majority replication. Startup records the
checkpoint with majority write concern. Later starts read the checkpoint. A failed check leaves
verification pending. Allow time to
scan retained history during the upgrade. The offline command always scans the 0.5.0 data
regardless of the checkpoint. Custom stores can implement this gate in `NodeStore.validateStoredKeys()`.

### Inventory stored node and lock owners

Use the unreleased `--owner-report` option with a stopped database and a read-only account.
The report requires the owner fields and collections present in Ratchet 0.6.1 and the current
schema. Use the older stored-key check above for a 0.5.0 database. Capture INFO output
from the CLI logger.

```sh
java -cp "$RATCHET_CLASSPATH" run.ratchet.store.migration.SqlStoredKeyCheck postgresql --owner-report
java -cp "$RATCHET_CLASSPATH" run.ratchet.store.mongodb.MongoStoredKeyCheck --owner-report
```

The report counts exact node ID and lock name spellings separately. Each `OWNER` record
shows the stored spelling, its proposed stripped spelling, and its definition and reference
counts. `FIELD_COUNT` breaks the totals down by storage field. Node references include lock
owners, job claims, retained execution history, resource permits, business-key holds and outbox
events. Job and recurring-job archive payloads are outside this report.
`COLLISION` lists the distinct stored spellings sharing one stripped spelling in the same
namespace. Reference-only spellings are included even when no node row remains.

A complete report ends with `CLEAN` or `REVIEW`. Padding, blank keys, controls, width violations
and collision groups require review. A missing SQL field or MongoDB collection, a missing
required owner, a non-string BSON value or a connection failure aborts the report. MongoDB
reads from a primary and verifies the inventory at majority read concern in the same causal
session. The command writes no data or checkpoint.

This full scan keeps counts per distinct spelling in memory. JDBC receives a fetch size of 512.
PostgreSQL uses a read-only transaction for cursor fetching. For large MySQL databases with
Connector/J, set `useCursorFetch=true` in the JDBC URL. Connector/J buffers a full result by
default. Keep adaptive response buffering enabled with the Microsoft SQL Server JDBC driver.
The fetch size is a hint for JDBC drivers that manage buffering differently.

### Preview the tag migration

The `--tag-report` option is unreleased. For Ratchet 0.6.0 or 0.6.1, use the stored-key
check described above.

The tag report compares stored tags with the 0.7.0 rule, Java `strip().toLowerCase(Locale.ROOT)`.
Run it against a stopped database, using the JDBC or MongoDB environment variables documented
above and a read-only account. SQL needs SELECT access to `scheduler_job_tag`, `scheduler_job`
and `scheduler_recurring_job`. MongoDB needs permission to list collections and read the two
live collections on their primaries. The report reads those collections at local read concern,
then scans at majority read concern in the same causally consistent session. It uses the configured
MongoDB client timeout while waiting for majority replication. Use the classpath containing this
diagnostic and its driver.
Pass the literal include and exclude settings for one worker configuration at a time. For example:

```sh
java -cp "$RATCHET_CLASSPATH" run.ratchet.store.migration.SqlStoredKeyCheck postgresql --tag-report --require-tag GPU --exclude-tag slow
java -cp "$RATCHET_CLASSPATH" run.ratchet.store.mongodb.MongoStoredKeyCheck --tag-report --require-tag GPU --exclude-tag slow
```

For other SQL stores, replace `postgresql` with `mysql`, `oracle` or `sqlserver`. Repeat
`--require-tag` or `--exclude-tag` for each configured value. Omitting the flags inventories
stored data only. The report cannot discover deployment settings. Keep writers stopped throughout. The first pass finds affected spellings, then a second pass
collects their memberships if the first pass or supplied filters produce findings.

`CLEAN` with exit code zero means the scanned memberships and supplied configuration need
no review under the new rule. `REVIEW` exits nonzero. A connection or schema error also exits nonzero and makes the report incomplete.
The command emits one INFO log message per tab-separated record through the CLI class logger.
Enable INFO for that class and capture the configured log destination. Within each message, strings are quoted, with whitespace, controls and non-ASCII UTF-16 units escaped.
`MEMBERSHIP` lists the owner kind, ID, stored value and proposed value, including already
canonical counterparts. `LEGACY_LOOKUP` adds the old application spelling before the proposed
value. `WORKER_FILTER` lists the require/exclude setting, its input, its old and proposed spelling.

- `EMPTY` and `EMPTY_WORKER_FILTER` mark nonempty spellings that become empty under the
  new rule. Give each affected placement group its own nonblank tag and update its
  worker filters before running the migration. An already empty stored spelling stays empty.
- `SAME_OWNER_COLLISION` means two stored spellings on one owner would share a key.
  `CROSS_OWNER_SPELLINGS` means the group includes distinct owners and spellings. Compare
  their membership lines before deciding whether to merge placement groups or rename them
  distinctly. A required tag can broaden placement and an exclusion can narrow it.
- For one node with both require and exclude settings, `WORKER_OVERLAP` shows how many
  required alternatives are excluded under each rule (`NONE`, `PARTIAL` or `ALL`).
  Requiring `gpu` and excluding U+3000 followed by `gpu` becomes `NONE → ALL`:
  `WORKER_NEWLY_UNMATCHABLE` means even future jobs cannot satisfy the proposed filter.
  Adding `cpu` to that requirement gives `NONE → PARTIAL`. CPU-only jobs can still match;
  jobs carrying the excluded GPU tag cannot. The report identifies newly, previously and
  no-longer excluded alternatives. `WORKER_ALREADY_UNMATCHABLE` identifies a preexisting
  conflict; unchanged overlap alone does not make the migration report exit nonzero.
- `NEW_ANNOTATION_MARKER` means a master would newly receive `recurring-annotation`. Check its
  registration provenance. Orphan cleanup can archive such a master if its business key is
  absent from registration and its creation time predates the cleanup cutoff.
- `MALFORMED_TAG_FIELD` identifies the owner and BSON type of a non-array field or non-string
  element. The check continues with the remaining owners.
- `EMPTY`, `INVALID_NULL`, `CONTROL` and `OVERWIDTH_UTF16` identify live values requiring
  individual review, including width or control risks in otherwise unchanged spellings. The corresponding worker settings are marked `EMPTY_WORKER_FILTER`,
  `CONTROL_WORKER_FILTER` or `OVERWIDTH_WORKER_FILTER`. Width is the portable 64-unit limit. Do not drop an empty worker
  requirement, which could convert a restricted worker into an unfiltered one.

The command performs no migration and writes no checkpoint.
All archive display strings are left alone; comma-separated archive text cannot recover the
original tag boundaries. How to reconcile ambiguous placement groups and marker provenance
remains an operator decision before any future migration.

## Terminal event outbox

`scheduler_event_outbox` is a table (or MongoDB collection) holding typed terminal event
snapshots keyed by event ID and indexed by `created_at`. Durable mode inserts rows in the
terminal completion transaction. Local delivery queues bounded deletes outside the transaction
callback; one leased relay recovers leftovers using the injected application clock minus orphan grace. Delivered
rows are deleted, so no retention timer is needed.

## Entity Model

The core logical model is `JobEntity`. In SQL stores it is split across a cold
metadata table (`scheduler_job`) and a hot executable queue table
(`scheduler_job_queue`). The cold table owns immutable job shape and terminal
history; the hot table exists only while a job is live and owns claim/poll
state. MongoDB maps the same logical model to collections. Supporting entities
handle batches, executions, workflow conditions, locks, nodes, structured logs,
resource limits, and archived jobs.

<div class="docs-diagram persistence-model-diagram" role="img" aria-label="Ratchet persistence model with scheduler_job as cold metadata, scheduler_job_queue as hot live state, and supporting tables for tags, executions, batches, workflow conditions, locks, nodes, logs, resources, and archive rows.">
  <div class="docs-diagram-table docs-diagram-card--primary">
    <div class="docs-diagram-table-header">
      <strong>scheduler_job</strong>
      <small>Cold metadata, immutable job shape, and terminal survivor fields.</small>
    </div>
    <div class="docs-diagram-fields">
      <span>job_id UUIDv7 PK</span>
      <span>priority + job_type</span>
      <span>payload + params</span>
      <span>max_retries + backoff</span>
      <span>cron_expr + zone_id</span>
      <span>idempotency_key</span>
      <span>business_key</span>
      <span>depends_on</span>
      <span>superseded_by</span>
      <span>caller_principal</span>
      <span>resource_name</span>
      <span>terminal status/error/result</span>
    </div>
  </div>

  <div class="docs-diagram-connector">
    <span>1:0/1 while live</span>
  </div>

  <div class="docs-diagram-table docs-diagram-card--active">
    <div class="docs-diagram-table-header">
      <strong>scheduler_job_queue</strong>
      <small>Hot claim/poll state. SQL claim, pickup, retry, pause, resume, and signal operations target this table.</small>
    </div>
    <div class="docs-diagram-fields">
      <span>job_id PK/FK</span>
      <span>status: PENDING, RUNNING, PAUSED, WAITING</span>
      <span>scheduled_time</span>
      <span>attempts</span>
      <span>picked_by + picked_at</span>
      <span>paused_from_status</span>
      <span>last_error</span>
      <span>version + updated_at</span>
      <span>signal_key</span>
      <span>signal_timeout</span>
      <span>signal_payload</span>
      <span>signal_delivery_id</span>
    </div>
  </div>

  <div class="docs-diagram-connector">
    <span>Supporting tables</span>
  </div>

  <div class="docs-diagram-row docs-diagram-row--tight">
    <div class="docs-diagram-card">
      <strong>scheduler_job_tag</strong>
      <small>Tags per job for search and affinity filters.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_job_execution</strong>
      <small>Execution attempts and history.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_batch</strong>
      <small>Batch parent metadata.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_batch_metrics</strong>
      <small>Reserved for older workers.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_workflow_condition</strong>
      <small>Workflow branch predicates and conditions.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_lock</strong>
      <small>Store-backed leases for singleton operations.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_node</strong>
      <small>Node registration and heartbeats.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_job_log</strong>
      <small>Structured job logs.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_resource_limit / permit</strong>
      <small>Resource capacity and active permits.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_job_archive</strong>
      <small>Archived terminal jobs.</small>
    </div>
    <div class="docs-diagram-card">
      <strong>scheduler_business_key_reservation</strong>
      <small>Active business-key uniqueness.</small>
    </div>
  </div>
</div>

### SQL Job Tables

The SQL stores denormalize a few immutable fields into `scheduler_job_queue`
(`job_type`, `priority`, `business_key`, `timeout_sec`, `max_retries`) so the
claim path can populate lightweight claim DTOs from one hot table.

| Column | Type | Purpose |
|--------|------|---------|
| `job_id` | `BINARY(16)`/`uuid` (UUIDv7) | Primary key, time-ordered |
| `scheduler_job.job_type` | `ENUM`/`TEXT` | Internal execution type (SINGLE, BATCH_CHILD, etc.) |
| `scheduler_job.priority` | `INT` | Priority ordinal (0=LOWEST to 4=CRITICAL) |
| `scheduler_job.payload` | JSON | Serialized job definition (target, method, args) |
| `scheduler_job.params` | JSON | Key-value parameters accessible via `JobContext` |
| `idempotency_key` | `VARCHAR(36)` UNIQUE | Globally unique deduplication key |
| `business_key` | `VARCHAR` | Active-unique key for concurrent execution prevention |
| `depends_on` | `BINARY(16)`/`uuid` | FK to parent job for chains |
| `superseded_by` | `BINARY(16)`/`uuid` | FK to replacement job |
| `caller_principal` | `VARCHAR(255)` | Captured Jakarta Security caller principal, if available |
| `resource_name` | `VARCHAR(100)` | Resource pool for permit acquisition |
| `terminal_status` / `terminal_error` | `ENUM`/`TEXT` / `TEXT` | Cold survivor fields set at terminal transition |
| `scheduler_job_queue.status` | `ENUM`/`TEXT` | Live lifecycle state (PENDING, RUNNING, PAUSED, WAITING) |
| `scheduler_job_queue.scheduled_time` | `TIMESTAMP` | When the job becomes eligible for polling |
| `scheduler_job_queue.attempts` | `INT` | Current attempt count while live |
| `scheduler_job_queue.picked_by` / `picked_at` | `VARCHAR(64)` / `TIMESTAMP` | Node claim ownership and claim time |
| `scheduler_job_queue.version` | `INT` | Optimistic locking version for live queue mutations |
| `scheduler_job_queue.signal_key` / `signal_timeout` | `VARCHAR` / `TIMESTAMP` | Signal-wait key and timeout for WAITING jobs |
| `scheduler_job_queue.signal_payload` / metadata | `TEXT` / `VARCHAR` | Delivered signal payload, decision metadata, and delivery id |

The `scheduler_business_key_reservation` table (or MongoDB collection) owns active business-key
uniqueness across queue jobs and recurring masters. Terminal rows keep their `business_key` for
audit/search, but they do not block a future active job from using the same key.

The physical column is wider in some stores, but the API contract is the portable minimum:
after trimming, a business key may contain up to 255 printable ASCII characters. Oracle can
count its `VARCHAR2(255)` limit in bytes. SQL Server stores business keys in `NVARCHAR(255)`
after V018, while the RI retains the portable ASCII restriction.

Idempotency keys follow the same API rule with a 36-character limit. Oracle stores them in
`VARCHAR2(36)` and SQL Server uses `NVARCHAR(36)`. Direct store callers can persist Unicode
keys on SQL Server; this does not expand the RI's cross-store API contract.

SQL Server also uses bounded `NVARCHAR` for resource names, tags, signal keys, node ids and
caller/configured text. The table above uses generic SQL type names; see the
[SQL Server deployment guide](../deployment/sqlserver.md#unicode-keys-and-migration-v018)
for its physical types. The migration gives key columns the binary `Latin1_General_100_BIN2` collation.
Free-text columns keep their existing collation. Values already
changed to `?` or an unaccented letter cannot be recovered by changing the column type.

### Indexes

SQL stores define hot queue indexes for the Poller and supporting cold-table
indexes for traversal/search. MongoDB defines analogous collection indexes in
`ratchet-store-mongodb`:

| Index | Columns | Purpose |
|-------|---------|---------|
| `idx_claim_executable` | `scheduler_job_queue(job_type, scheduled_time, priority, job_id)` for pending rows | Executable claim filter |
| `idx_queue_orphan` | `scheduler_job_queue(status, picked_at, picked_by)` | Orphan recovery by node |
| `pk_scheduler_business_key_reservation` | `scheduler_business_key_reservation(business_key)` | Active business-key uniqueness and lookup |
| `idx_job_depends_on` | `scheduler_job(depends_on)` | Chain/workflow traversal |
| `idx_job_superseded_by` | `scheduler_job(superseded_by)` | Replacement lookup |
| `idx_job_created_at` | `scheduler_job(created_at)` | Operational search and retention |
| `idx_rec_claim` | `scheduler_recurring_job(next_fire) WHERE is_paused = FALSE` (PostgreSQL) / `scheduler_recurring_job(is_paused, next_fire)` (MySQL) | Recurring-master claim scheduling |
| `idx_signal_key_status` | `scheduler_job_queue(signal_key, status)` | Atomic signal delivery by key |
| `idx_signal_timeout_status` | `scheduler_job_queue(status, signal_timeout)` | Signal timeout scans |
| `idx_signal_delivery_id` | `scheduler_job_queue(signal_delivery_id)` | Signal delivery event lookup |

## UUIDv7 Identifiers

Ratchet uses **RFC 9562 §5.7 UUIDv7** for primary keys. UUIDs are 128-bit values that are time-ordered, coordination-free, and globally unique.

### Layout

<div class="docs-diagram uuid-diagram" role="img" aria-label="UUIDv7 layout: 48 bits timestamp, 4 bits version, 12 bits rand_a, 2 bits variant, and 62 bits rand_b.">
  <span class="fit-kicker">128-bit UUIDv7 layout</span>
  <div class="uuid-strip">
    <div class="uuid-segment docs-diagram-card--primary">
      <strong>unix_ts_ms</strong>
      <small>48 bits</small>
    </div>
    <div class="uuid-segment">
      <strong>ver</strong>
      <small>4 bits</small>
    </div>
    <div class="uuid-segment docs-diagram-card--active">
      <strong>rand_a</strong>
      <small>12 bits</small>
    </div>
    <div class="uuid-segment">
      <strong>var</strong>
      <small>2 bits</small>
    </div>
    <div class="uuid-segment docs-diagram-card--store">
      <strong>rand_b</strong>
      <small>62 bits</small>
    </div>
  </div>
</div>

| Field | Bits | Purpose |
|-------|------|---------|
| `unix_ts_ms` | 48 | Wall-clock millisecond timestamp |
| `ver` | 4 | Version constant `7` |
| `rand_a` | 12 | Per-millisecond monotonic counter |
| `var` | 2 | RFC 9562 variant constant `10` |
| `rand_b` | 62 | Cryptographic random (SecureRandom) |

### Properties

- **Time-ordered:** The 48-bit timestamp prefix preserves B-tree locality: inserts cluster at the right edge, and range scans by time work directly.
- **Monotonic within a millisecond:** `rand_a` is used as a per-ms counter; on overflow inside a single ms, generation busy-spins via `Thread.onSpinWait` until the wall clock advances (RFC 9562 §6.2 wait-for-tick). The timestamp is never advanced past wall-clock time.
- **Coordination-free:** 62 bits of randomness in `rand_b` make collisions vanishingly unlikely without inter-node coordination.
- **128-bit `java.util.UUID`:** Standard Java type, no special storage adapter on PostgreSQL (native `uuid`). MySQL stores as `BINARY(16)` and uses the MySQL store's `META-INF/orm-mysql.xml` mapping plus `UuidByteArrayConverter` so non-Hibernate JPA providers bind UUID fields as 16 bytes. Oracle stores as `RAW(16)` and uses the Oracle store's `META-INF/orm-oracle.xml` mapping plus `UuidRawConverter` the same way. SQL Server stores as `BINARY(16)` and uses the SQL Server store's `META-INF/orm-sqlserver.xml` mapping plus `UuidByteArrayConverter` the same way. MongoDB stores BSON UUID subtype 4 (`UuidRepresentation.STANDARD`).

### Utility Methods

```java
// Generate a new UUIDv7
UUID id = UuidV7Factory.create();
```

### Why UUIDv7 Instead of TSID or Auto-Increment

| Concern | Auto-Increment | TSID | UUIDv7 |
|---------|---------------|-------------------|--------|
| Multi-node generation | Requires coordination | Manual node-id slot (10 bits = 1024 nodes) | Coordination-free |
| Concurrent generators before collisions | n/a | ~38 (birthday paradox on 10-bit node + 12-bit seq) | Effectively unbounded (62 random bits) |
| Insert contention | B-tree hotspot | Distributed | Distributed (timestamp prefix only) |
| Temporal ordering | Needs `created_at` | Embedded | Embedded |
| Range scan by time | Needs index | Use ID | Use ID |
| Migration / merge | Conflicts | Risk if node ids reused | Globally unique |

## JobStore SPI

The mandatory `JobStore` interface composes the persistence concerns every store must provide. Optional capabilities are **not** part of it: a store advertises one by also implementing its interface, and callers probe for it with `capability()` rather than assuming it is present. A minimal backend implements only the core through one CDI bean; the shipped MySQL, PostgreSQL, Oracle, and SQL Server stores advertise every capability. The MongoDB store advertises every capability except `TransactionalCompletionStore`, so it cannot run [transactional jobs](./transactional-jobs.md).

```java
public interface JobStore
    extends JobCrudStore,
            JobClaimStore,
            JobTerminalStore,
            JobRetryStore,
            JobPauseStore,
            JobBatchStatusStore,
            JobBulkStore,
            NodeStore,
            TagStore {

    // Probe for an optional capability this store may also implement.
    default <T> Optional<T> capability(Class<T> type) {
        return type.isInstance(this) ? Optional.of(type.cast(this)) : Optional.empty();
    }
}
```

### Core Interface Responsibilities (mandatory)

| Interface | Responsibility |
|-----------|---------------|
| `JobCrudStore` | Create, read, update, delete individual jobs |
| `JobClaimStore` | Atomic batch claiming (`SKIP LOCKED` for SQL stores, atomic updates for MongoDB), and the current claim behind `JobContext.isCurrentAttempt()` |
| `JobTerminalStore` | Terminal success, failure, and cancellation transitions |
| `JobRetryStore` | Retry scheduling and attempt-state updates |
| `JobPauseStore` | Pause and resume transitions |
| `JobBatchStatusStore` | Non-terminal status, pickup, and orphan operations |
| `JobBulkStore` | Bulk operations (DLQ purge, batch insert) |
| `NodeStore` | Node registration, heartbeat, and crash recovery |
| `TagStore` | Job tag writes |

### Optional Capability Responsibilities

| Capability | Responsibility |
|-----------|---------------|
| `RecurringJobStore` | Recurring-master persistence (claim, advance, cancel/archive) |
| `BatchStore` | Batch parent/child management, progress tracking, and metrics |
| `WorkflowConditionStore` | Workflow condition persistence and retrieval |
| `SignalStore` | Atomic signal delivery, signal-timeout scans, and signal-event lookup |
| `ResourcePermitStore` | Resource permit acquisition and release |
| `EventOutboxStore` | Durable terminal event reads and bounded deletion; rows commit on `JobCompletionPlan` |
| `TransactionalCompletionStore` | Resolves uncertain claim and completion commits and reads current rows for completion planning in the caller's transaction (optional, SQL stores only) |
| `LockStore` | Distributed lock acquisition and release |
| `ArchiveStore` | Job archival to the archive table/collection |
| `JobQueryStore` | Read-only list/detail/queue-health queries and tag lookups |
| `JobAnalyticsStore` | Aggregate counts, rate statistics, and percentile metrics |
| `JobAuditStore` | Execution history recording and structured job log storage |
| `JobPropertyStore` | Indexed plaintext extension metadata (`scheduler_job_properties`), intended to be write-once at submission |
| `JobStateStore` | Mutable per-job, per-namespace JSON state with version CAS (`scheduler_job_extension_state`), used by core features and extensions; encrypted at rest when payload encryption is on |

Archiving copies property and state data for whichever capabilities the store advertises, as denormalized JSON.

Per-job state is limited to 1 MiB (1,048,576 UTF-8 bytes) of plaintext per namespace, before encryption.

### Why a Core-Plus-Capabilities Split?

The decomposition serves multiple purposes:

1. **No forced surface:** A store implements only what its backend can support. An in-memory test double or a Redis backend can ship the core and skip archiving, analytics, or distributed locks.
2. **Conditional conformance:** The TCK reports a capability contract as `N/A` for a store that does not advertise it, so a core-only store stays conformant rather than failing for absent features.
3. **Cognitive load:** Each interface has a focused, understandable contract.
4. **Dependency injection:** RI services depend only on the interfaces they need (e.g. `Poller` depends on `JobClaimStore`, not the full `JobStore`), and resolve optional capabilities through a nullable `Instance<T>`.

## Constraint Detection

Different databases report constraint violations differently. The `ConstraintDetector` interface abstracts this:

```java
public interface ConstraintDetector {
    @Nullable String constraintName(Exception e);
    boolean isDuplicateKey(Exception e);
    default boolean isDuplicateBusinessKey(Exception e);
    boolean isDeadlock(Exception e);
    boolean isTransientConnectionFailure(Exception e);
}
```

Each SQL store module provides a dialect-specific implementation:

- **MySQL:** Parses for "Duplicate entry" in the error message
- **PostgreSQL:** Checks SQL state codes (23505 for unique violation, plus deadlock/serialization and connection-failure states)

This is used primarily for idempotency key enforcement: when a duplicate key is detected, the submission is silently rejected rather than throwing an error to the caller.

### Read-only databases

After a failover, connections can still reach a database that answers but refuses every write. The
stores treat the errors below like a lost connection and throw `RatchetTransientStoreException`. A
job whose body has finished [keeps its success](./execution-model.md#when-the-success-write-has-to-wait)
until the database accepts it. A [`@TransactionalJob`](./transactional-jobs.md#rollbacks-and-retries)
is different: it rolls back and can run its body again. A job that has not started is given back
without using an attempt. Your own code gets the same exception when it submits a job in that time.

MySQL has one case in which this does not work. If the server becomes read-only after the last
statement of a transaction, it refuses the `COMMIT`. The transaction manager reports that error, so
the store cannot translate it. If this happens while Ratchet records the start of a job, the job
uses an attempt and follows its retry policy. The same applies to a `@TransactionalJob` whose `COMMIT`
is refused. Any other job whose body has finished still keeps its success. If it happens in your own
transaction, your code gets the error of the transaction manager.

| Store | Error | Meaning |
|-------|-------|---------|
| PostgreSQL | SQLState `25006` | The server is a standby, or `default_transaction_read_only` is on |
| MySQL, MariaDB | `1290`, if the message names `--read-only` or `--super-read-only` | The server runs with that option |
| MySQL, MariaDB | `1836` | The server runs in read-only mode |
| Oracle | `ORA-16000` | The database or pluggable database is open for read-only access |
| SQL Server | `3906` | The database is read-only or is a readable secondary |
| SQL Server | `976`, `983` | The availability replica is a secondary or is changing role |
| MongoDB | `10107`, `13435`, `10058`, `189`, `11600`, `11602`, `13436`, `91` | The server is not the primary, is stepping down, recovering or shutting down |
| MongoDB | `134` | The server has no majority-committed data to read yet |
| MongoDB | `371` | An administrator blocked user writes |

Some errors look similar but stay ordinary errors, because waiting does not clear them or because
they can concern a single table: a full disk, a read-only tablespace or table, and a transaction that
your code started as read-only. PostgreSQL is the exception. It reports `25006` for both a standby and
a read-only transaction, so a job submitted inside your own read-only transaction also gets
`RatchetTransientStoreException`. Submit it in a transaction that can write.

SQL Server error `978` also stays an ordinary error, because it depends on the application intent of
the connection. It comes from a secondary that accepts only read-intent connections.

## DDL Schema

SQL store modules ship DDL as plain SQL files in `src/main/resources/ddl/`. The `*-schema.sql` file is the authoritative clean-install schema for that dialect, and it reserves a `ratchet_schema_version` table for ordered upgrades.

Ratchet still does not run migrations automatically by default. Your application remains responsible for applying schema changes, whether through Flyway, Liquibase, or another deployment-time mechanism. Each SQL store ships its ordered migration scripts under `ddl/migrations/<dialect>/` (for example `ddl/migrations/postgresql/`), named with the `V###__description.sql` convention. Those ordered `V*` files must compose to the same schema shipped in the clean-install DDL.

For SQL stores, if you do not already use a migration framework, `ratchet-store-core` also exposes `SchemaMigrator`, a small optional utility that discovers ordered `V*` scripts, serializes startup with a database advisory lock, validates checksums in `ratchet_schema_version`, and applies only pending scripts. Call it from a `SchedulerLifecycleHook.beforeStart` hook so migrations finish before the poller starts claiming jobs.

```
stores/ratchet-store-mysql/src/main/resources/ddl/mysql-schema.sql
stores/ratchet-store-postgresql/src/main/resources/ddl/postgresql-schema.sql
```

MongoDB does not ship SQL DDL. The `ratchet-store-mongodb` module creates the required collections and indexes at startup.

### UUID Inspection by Store

- **PostgreSQL:** query UUID columns directly; `psql` renders native `uuid`
  values as hyphenated strings.
- **MySQL:** raw `BINARY(16)` values are not readable in CLI output. Apply the
  optional `ddl/views/vw_jobs.sql` operator views and query those views for
  hyphenated UUID strings. The views use `BIN_TO_UUID(col)` with no swap flag;
  `BIN_TO_UUID(col, 1)` is for MySQL's UUIDv1 time-reorder format and does not
  match Ratchet's Java-standard byte order.
- **MongoDB:** use a `MongoClient` configured with `UuidRepresentation.STANDARD`
  so BSON subtype 4 UUID values round-trip correctly; `mongosh` renders them as
  `UUID("...")`.

## Optimistic Locking

SQL stores use native queue updates and MongoDB uses atomic filter-and-update operations. The `version` column guards optimistic state transitions. A separate monotonic `claim_seq` advances on every claim and fences owner writes: a stalled worker cannot overwrite a newer claim's outcome or retry count. Execution remains at least once, so external side effects need idempotency. The engine uses compare-and-swap patterns for critical transitions:

```java
// Atomic status transition — fails if another thread changed the status
boolean success = jobStore.compareAndSwapStatus(
    jobId, JobStatus.RUNNING, JobStatus.SUCCEEDED, null);
```

Combined with `FOR UPDATE SKIP LOCKED` in SQL stores or atomic document claiming in MongoDB, this ensures a ready job is claimed by only one node at a time.

## Related

- [Architecture Overview](./overview.md) -- Module structure and SPI overview
- [Execution Model](./execution-model.md) -- How job claiming works
- [Clustering](./clustering.md) -- Multi-node persistence considerations
- [Job Lifecycle](./job-lifecycle.md) -- State transitions stored in the database

## Checkpoint state

Ratchet stores each job's checkpoint in the `ratchet.checkpoint` job-state namespace.
The JSON contains a `value` string. Payload encryption also protects this state at rest.
Namespaces starting with `ratchet.` are reserved for Ratchet. Use another prefix for
application state. See [Checkpoints](../api-reference/job-context.md#checkpoints) for
transaction and retry behavior. `JobContext.runInTransaction` saves to the same row, in the
transaction of the unit's work.

Ratchet stores progress in the `ratchet.progress` job-state namespace next to
`ratchet.checkpoint`. It holds the latest `done`, `total`, and ISO-8601 `reportedAt`
values. Progress is observational and best effort. Reports are not tied to transaction
commit or rollback. See [Progress](../api-reference/job-context.md#progress-1).

Ratchet counts continuations in the `ratchet.continuation` job-state namespace. Each
increment writes `{"count": n, "claimSeq": c}`, where `count` is compared with
`ratchet.execution.max-continuations` and `claimSeq` is the claim that wrote it. The reset
after a job reaches the limit writes `{"count": 0}` without a `claimSeq`. Both forms are
normal state. See [Continuation](../api-reference/job-context.md#continuation).
