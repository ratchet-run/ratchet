---
title: Upgrading
description: Coordinated upgrade and rollback procedures for Ratchet, including the move from 0.5.0 to 0.6.0.
---

# Upgrading

## Deploy new job classes

This section is about your own application: a deployment that adds or renames job classes while nodes
with the old version still run. To upgrade Ratchet itself, use the version sections below.

Any node can claim any job unless [worker tags](../api-reference/spi-interfaces.md#nodetagaffinityprovider)
keep it away. An old node can therefore claim a job whose class only the new version has. Since 0.7.0
the old node gives that job back, so a node with the new version can run it. It does this when one of
these is missing on the node:

- the job's class or method
- the bean class or method of a recurring job
- the class or method of the job's `onSuccess` or `onFailure` callback
- the class or method of a [workflow condition](../concepts/workflows.md#when-a-condition-cannot-be-loaded)
  on the job, such as `when(...)` or `whenResult(...)`

The job goes back to `PENDING` and is due again after 30 to 40 seconds. Ratchet charges no attempt,
takes no resource permit, writes no execution history and publishes no start event.

The wait has a limit, so a job whose class was deleted does not stay in the queue forever. Ratchet
stores on the job when its code was first found missing, by the database clock. The limit is 1 hour
from that time. Restarts, other nodes and normal retries do not extend it. Change it with
[`ratchet.execution.missing-target-grace-seconds`](./configuration-reference.md#missing-job-code).
After the limit, the next node that claims the job and does not have its class or method fails it,
and the job goes to the dead-letter queue. A run of a recurring job follows its retry policy first. If
only a callback is missing, the job runs and the callback fails. If only the class of a workflow condition
is missing, the job runs and keeps its result, but its [route is not decided](#jobs-and-batches-with-workflow-conditions).

Ratchet clears the stored time when a node that has the code starts the job. It also clears it when
you retry a failed job with `retryJob`, so that job can wait for another hour.

Plan the deployment with these limits in mind:

- Old nodes can win every claim. Each claim by an old node costs the job another 30 to 40 seconds,
  and the job can reach the limit if most nodes are still old.
- Nodes that run a Ratchet version before 0.7.0 still send such a job to the dead-letter queue at
  once.
- A job class that your `ClassPolicy` refuses, or a method that is not public, is not missing. The job
  still fails at once. The same is true of a job class that exists but cannot be loaded because a class
  that it needs is missing. A workflow condition does not fail the job. If the condition is refused or not
  public, it counts as not matched. If a class that it needs is missing, the
  [route is not decided](#jobs-and-batches-with-workflow-conditions).

Since 0.7.0, the same wait and the same limit apply to a job whose stored data a node cannot decode, for
example because the new version stores a setting, such as a backoff policy, that the old one does not know.
After the limit the job fails and goes to the dead-letter queue, without its `onFailure` callback. See
[Stored data of a job cannot be read](../troubleshooting/common-issues.md#stored-data-of-a-job-cannot-be-read).
A job that the new version encrypted in a newer format does not use the limit. An old node gives it back
with no time limit, until a new node runs it. If the new version paused a job from a status that the old one
does not know, `resumeJob` on an old node throws an `IllegalStateException` and the job stays `PAUSED`.
Resume it on a new node.

Since 0.7.1, an old node skips finished jobs with an unknown job type or terminal status when it
counts and selects jobs to archive. On MongoDB it also skips jobs with an unknown `paused_from_status`.
These jobs stay in `scheduler_job` until a node that knows the values archives them. On a node that runs
a version before 0.7.1, one such job can make every archive pass fail until a newer node archives it.

To avoid the wait, deploy the new classes to every node first and submit jobs that use them
afterwards. If you cannot do that, give the new jobs a tag that the old nodes exclude, or raise the
limit above the time that your deployment takes. If you rename or delete a job class, keep the old
class until no stored job uses it.

### Jobs and batches with workflow conditions

Ratchet looks up the code of every condition before the job's body runs, so a job can also wait for a
condition that would not have been needed. After the limit the body runs on a node without the class,
and the conditions are then evaluated in their usual order:

- If a condition before the missing one matches, its branch runs.
- When Ratchet reaches the condition that it cannot load, it stops. It cannot know which branch is the
  right one, so no conditional branch runs. Each branch from that condition on is canceled, and its
  last error names the job, the branch and the missing code. Ratchet logs the same text as an error and
  publishes one `ChainFailedEvent`. Steps added with `.then()` still run.

`retryJob` does not bring the canceled branches back. Submit their work as new jobs.

A batch is completed by the node that runs its last item, and that node can be an old one. If the node
does not have the class of a `thenWhenBatch(...)` condition, it leaves the batch open. The
[batch recovery scan](../concepts/batches.md#batch-recovery) tries again. Each node runs its first scan within a minute
after it starts and then one every 15 minutes
([`ratchet.batch.recovery-interval-seconds`](./configuration-reference.md)). The first node that has the
class completes the batch. The same limit of 1 hour applies, counted from the first node that could not load the
condition.

In two cases Ratchet does not wait and the route is undecided at once: when another node ends a job whose
node crashed too often, and when the condition's class exists but a class that it needs is missing.

### Storage change in 0.7.0

The stored time is a new nullable column, `scheduler_job_queue.target_missing_since`. It is added by
`V031__target_missing_since.sql` on MySQL, V025 on PostgreSQL, V027 on Oracle and V028 on SQL Server.
Adding it does not rewrite existing rows on the tables that Ratchet creates. If you changed the
MySQL table to `ROW_FORMAT=COMPRESSED`, MySQL rebuilds the whole table instead, so plan the time and
the disk space for that. MongoDB needs no migration. A custom store must implement `JobRetryStore.releaseClaimForMissingTarget`,
`JobRetryStore.markMissingTarget` and `JobRetryStore.clearMissingTarget`; see
[Release a claim whose code is missing](../advanced/spi-implementation.md#release-a-claim-whose-code-is-missing).

## Old nodes refuse a newer schema

SQL stores record each migration they apply in the `ratchet_schema_version` table. At startup a
node compares that table with the migrations in its own version of Ratchet. If the table holds a
migration the node does not have, the node refuses to start, and it runs no migration script. The
error names the highest migration recorded in the database and the highest one the node supports.
There is no setting that turns this off.

Once a newer migration is recorded, an old node cannot restart. That includes a node that crashes or is
rescheduled partway through a rolling deployment. Upgrade the node instead.

You also cannot roll back only the application. Restore the database backup from before the
upgrade together with the old version, as described in
[Rolling back to 0.5.0](#rolling-back-to-0-5-0). Do not delete rows from `ratchet_schema_version`
to get past the error.

Two releases with the same migrations, such as 0.6.0 and 0.6.1, can start against the same
database, so this check does not block an upgrade or rollback between them.

The check runs only at startup. It does not stop an old node that is already running when a new
node migrates the schema, so stop the old nodes first when a release asks you to.

The check does not protect you in the cases below. Keep old nodes stopped yourself when:

- you use MongoDB
- Jakarta EE or Quarkus runs with `ratchet.schema.auto-migrate=false`, their default
- your own migration tool manages the schema, so `ratchet_schema_version` is missing, empty or does
  not list what the tool applied
- the old node runs Ratchet 0.6.1 or earlier, unless it is on Spring Boot or Micronaut with
  `ratchet.schema.auto-migrate=false`

## Saved log encryption

Apply MySQL V035, PostgreSQL V029, Oracle V031 or SQL Server V032 before starting
workers that use the new log columns. MySQL widens the message to `LONGTEXT`.
Each value has its own encryption flag and indexed key id. The flags default to
false and the ids default to null. Existing rows stay readable and running older
workers can omit the columns. MongoDB treats missing flags as false.

On MongoDB, upgrade every node to 0.7.1 before turning on saved logs. An older node
that deletes or archives a job leaves its lines in the store until the next log purge.

## Upgrade from 0.7.0 to 0.7.1

Run the migration for your SQL store before starting a 0.7.1 worker. MySQL V034,
PostgreSQL V028, Oracle V030 and SQL Server V031 add `scheduler_batch.child_run_time_ms`.
The default is zero. Keep `scheduler_batch_metrics` in place. An older node that is
already running can still finish children because it can update that table and omit
the new column. **Where Ratchet checks the schema at startup, an older node cannot
restart after migration.** Replace it with a 0.7.1 node.

MongoDB needs no backfill. A missing field counts as zero. On every store, the combined
child run time can be too low for batches in progress during the upgrade. Older workers
count finished children without adding their run time. Retrying a child that failed on an
older node also subtracts time that the node never added.

Remove `run.ratchet.store.entity.BatchMetricsEntity` from `persistence.xml` and any ORM
mapping files you maintain. Ratchet supplies the updated mappings. Custom stores must
add the final attempt time to each batch counter update and subtract it on replay.
See [batch samples](../advanced/metrics-collection.md#batch-samples) for the new metrics.

## Upgrade from 0.5.0 to 0.6.0

**Schedule downtime for every store, including MongoDB.** A 0.5.0 worker can still be executing
under a permit whose identifier predates claim-based ownership. On MongoDB, 0.5.0 releases a
permit by resource and job ID. A delayed release from an older attempt can therefore remove a
newer attempt’s permit for the same job and admit another worker early. SQL migration V009 also
drops a column that 0.5.0 maps when it reads scheduler nodes.

1. Rehearse on a restored copy of your 0.5.0 database with workers isolated from production
   services. Record pending jobs, recurring definitions, workflow dependencies and retained
   executions on the copy. Migrate it, run a controlled pending job and workflow on 0.6.0, and
   verify their histories. Rehearse rollback against the recorded state.
2. Stop producers and prevent new claims and recurring submissions. Drain running bodies on every
   worker, including bodies whose queue entry already says canceled or timed out. Confirm pending
   terminal outcome writes have finished before shutting down the workers. Stop retention,
   administrative writers and automatic restarts, and confirm all production writers have exited.
3. With production writes stopped, record the pending job IDs and states, recurring definitions,
   workflow dependencies and retained execution histories in production. Immediately take a
   consistent backup including migration history. Keep this production inventory with the backup
   and the matching 0.5.0 application, configuration and encryption keys. Verify restore works.
4. Run the [read-only stored-key check](../concepts/persistence.md#check-the-stopped-database-before-migration)
   against the stopped 0.5.0 database. Reconcile affected values with producers and workers and
   rerun the check until it passes. On MySQL follow the
   [V021 key checks](./mysql.md#key-comparison). On SQL Server follow the
   [V018 Unicode and length checks](./sqlserver.md#unicode-keys-and-migration-v018).
5. Run the production migration separately from worker startup. Use your external migration tool
   or a migration-only process that initializes the store without starting the Ratchet runtime.
   Normal Spring Boot and Micronaut startup also starts polling. For SQL, apply the complete
   chain after V008 through the [release endpoints](#storage-changes). Follow the
   [stored job tag migration](#migrate-stored-job-tags) for the Java step in a populated SQL
   upgrade, plain SQL bootstrap on a new database, and MongoDB initialization before
   validation-only startup. Allow time for the table copies and index rebuilds described below.
6. Keep all production workers and producers stopped while checking the migrated records against
   the production inventory saved with the backup. Starting one worker enables polling and
   recurring scheduling and can run any eligible work.
7. Before restarting writers, ensure that records of submissions, execution attempts and
   outcomes, external effects and available idempotency keys will survive the rollback window.
   Keep existing records complete by configuring retention and archival and preventing destructive
   administrative cleanup, or export the records as work occurs. Once the production checks and
   isolated rehearsal pass, start workers with matching 0.6.0 artifacts, then resume producers.

### Rolling back to 0.5.0

Stop submissions, drain the new workers and stop every writer. Before restoring, verify that
the records cover every submission, attempt and external effect from the backup through
shutdown, including work already pending in the backup. Save this evidence outside the store
being restored. If an attempt or effect is uncertain, keep workers and producers offline and
check producer records and downstream systems.
If you cannot resolve the gap, preserve the upgraded store and plan a forward repair. Once the
evidence is complete, restore the pre-upgrade backup with the matching 0.5.0 binaries and
configuration and keep workers stopped. Reconcile those submissions and executions against external side effects
and idempotency records. A job that ran on 0.6.0 can be pending again after restore. Resolve any
risk of repeating its effects before starting workers or replaying submissions. For each
post-backup submission missing after restore, record its disposition. Re-submit work that still
needs to run and record its new job ID. For work already completed or intentionally discarded,
record the evidence or reason. Verify pending jobs, recurring definitions, workflow state and
retained history against the production inventory saved with the backup and the disposition
record, then resume the 0.5.0 fleet.

### Storage changes

The final SQL migrations for 0.6.0 are **V025 on MySQL, V023 on SQL Server, and V021 on
PostgreSQL and Oracle**. From the 0.5.0 V008 ledger, this adds 17 migrations on MySQL,
15 on SQL Server, and 13 each on PostgreSQL and Oracle.

SQL stores gain `V009__drop_node_info.sql`, which drops the unused `scheduler_node.node_info`
column. Ratchet never wrote to it, so no data is lost. Apply it through the configured migration
mechanism, or use the updated canonical schema for new installations. MongoDB needs no migration
for this field. Ratchet ignores any empty `node_info` fields on existing node documents.

MySQL also gains `V010__widen_text_columns.sql`, which changes ten `TEXT` columns to `MEDIUMTEXT`.
Values over 64 KB, such as large signal payloads, extension state, encrypted values and long error
messages, then fit on MySQL as they already do on the other stores. To change a column type, MySQL
copies the whole table, and writes to that table wait until the copy finishes. On a large
installation, run this migration in a quiet window.

MySQL also gains `V013__priority_int.sql`, which changes `priority` from `TINYINT UNSIGNED` to
`INT` on `scheduler_recurring_job`, `scheduler_job`, `scheduler_job_queue` and
`scheduler_job_archive`, as the other stores already declare it. Hibernate schema validation then
passes on MySQL without a mapping file. Values, defaults and check constraints are unchanged. Like
`V010`, it copies each table and blocks writes to it until the copy finishes, so run it in a quiet
window on a large installation.

PostgreSQL and Oracle also gain `V013__batch_reducer.sql`. Besides adding two `scheduler_batch`
columns, it rebuilds `idx_job_depends_on` on `scheduler_job` as `(depends_on, job_id)` so batch
results can be read in pages. The migrator runs the PostgreSQL script in one transaction, so reads
and writes on `scheduler_job` wait until the new index is built and the transaction commits. On
Oracle, the index build blocks writes to `scheduler_job` while it runs, and the drop and the create
each fail with ORA-00054 if another transaction is writing to the table at that moment. Oracle DDL
commits as it goes, so if the script stops between the drop and the create, the index stays missing
until the script runs again. Running it again is safe. On a large installation, plan a maintenance
window for this migration, and on Oracle stop the nodes that write to `scheduler_job` first. MySQL
and SQL Server only add the columns. MongoDB replaces the old single-field index of the same name
when the store starts.

Every SQL store also gains the partition set tables, in `V014__partition_sets.sql` on PostgreSQL,
Oracle and SQL Server and in `V016__partition_sets.sql` on MySQL. The new tables start empty, so
their indexes build at once. The script also adds two nullable columns to `scheduler_batch` and
builds `idx_batch_partition_set` over its existing rows. The migrator runs the PostgreSQL script in
one transaction, and adding the columns locks `scheduler_batch` until it commits, so reads and
writes on that table wait while the index is built. On Oracle and SQL Server the index build blocks
writes to `scheduler_batch` while it runs, and on Oracle the DDL fails with ORA-00054 if another
transaction is writing to the table at that moment. Running the script again is safe. MySQL adds
the columns and builds the index online, so writes continue. `scheduler_batch` has one row per
batch, so this is usually quick, but on an installation that keeps many batches, run it in a quiet
window. MongoDB creates the new collections and indexes when the store starts.

SQL stores also gain a migration that adds the `scheduler_resource_waiter` table
(`V017__resource_waiter.sql` on MySQL, `V015__resource_waiter.sql` on PostgreSQL, Oracle and SQL
Server). The table holds the jobs waiting for a resource permit, so they are served in order and a
released permit wakes them on any node. MongoDB creates the collection and its index when the store
starts. With `ratchet.schema.auto-migrate=false` on Spring Boot or Micronaut, a MongoDB node only
validates the schema, so create the `scheduler_resource_waiter` collection and its
`idx_resource_waiter_order` index before you start it. The store JAR's `ddl/mongodb-init.js` creates
both.

Every SQL store also gains `scheduler_job.row_version`, in `V016__job_row_version.sql` on
PostgreSQL, Oracle and SQL Server and in `V018__job_row_version.sql` on MySQL. Every write to a job
row advances it, and `save()` uses it to reject a stale entity, for terminal jobs as well as live
ones. The column is `NOT NULL` with a default of 0. MySQL, PostgreSQL and Oracle add such a column
by changing only table metadata, so the migration is quick. SQL Server does the same on Enterprise
edition; other editions write every row of `scheduler_job`, so run it in a quiet window on a large
installation. Only upgraded writers advance `row_version`. MongoDB needs no change for this counter.

SQL stores also gain a migration that adds three nullable columns and the `idx_bk_held_until` index
to `scheduler_business_key_reservation` (`V019__business_key_hold.sql` on MySQL,
`V017__business_key_hold.sql` on PostgreSQL, Oracle and SQL Server). They let a cancelled running
job keep its business key until its body ends. Adding the columns changes only table metadata.
Building the index reads every row of the table, which has one row for each business key in use,
even though the new columns start empty. On PostgreSQL, Oracle and SQL Server, writes to the table
wait while the index is built, so on an installation with many keyed jobs, run the migration in a
quiet window. On Oracle the DDL fails with ORA-00054 if another transaction is writing to the table
at that moment. Running the script again is safe. MySQL adds the columns and builds the index
online, while writes continue. MongoDB creates the `idx_bk_held_until` index when the
store starts. With `ratchet.schema.auto-migrate=false` on Spring Boot or Micronaut, create it before
you start the node; the store JAR's `ddl/mongodb-init.js` creates it. See
[Cancelling a running job](../concepts/execution-model.md#cancelling-a-running-job) for hold duration and release. A custom store must also keep a hold through deletes,
archival and cancel by tag, as described in
[Business-key holds after a running cancel](/conformance/adopting-the-tck#business-key-holds-after-a-running-cancel).

Extension state is now limited to 1 MiB of UTF-8 per namespace on every store. A store rejects
larger state with `IllegalArgumentException`.

### Check legacy key spellings before migration

After stopping all writers and taking the rollback backup, run the 0.6.0 read-only preflight
against the populated 0.5.0 database before applying any migration. It shows stored node IDs,
lock names and owners, signal keys and execution targets with invalid whitespace. Resolve each
reported spelling and its references offline, preserving distinct owners when values collide.
Then run the check again. [Preflight commands and repair procedure](../concepts/persistence.md#check-the-stopped-database-before-migration).

The final SQL migration provisions the pending `strip-stored-keys-v1` checkpoint after the tag
migration and any comparison migration. The first worker records completion only after a clean
scan. MongoDB records the same checkpoint in `scheduler_store_migration`. A failed startup
leaves workers stopped and can leave schema changes applied.

### Upgrade live tags to Unicode whitespace stripping in 0.7.0

Stop all Ratchet workers, writers and recurring registration. Back up the database and keep a
copy of the original deployment configuration. Run the [read-only tag report][tag-report]
once for each actual worker's required and excluded tags. A report without worker settings only
covers stored data. Check both inclusion and exclusion changes before deciding which jobs should
remain eligible. Reconcile conflicting spellings with distinct names or rename the stored
memberships and their worker settings deliberately while writers remain stopped. A recurring
master must never acquire the reserved annotation tag solely because its spelling was stripped.

The report labels a spelling such as U+3000 alone with `EMPTY` for a live owner or
`EMPTY_WORKER_FILTER` for a worker setting. Give that placement group a distinct nonblank
name, replace the exact spelling in the reported live memberships, and update the corresponding
required and excluded filters. Keep the filter membership and routing restrictions intact.
Rerun the report for every worker before resuming the migration. Existing empty tags keep
their spelling on stores that support it. The migration refuses to turn a nonempty value into
an empty one, which Oracle would store as NULL.

The migration refuses ambiguous spellings, invalid tags and newly introduced annotation markers
before rewriting the live memberships. Set `-Dratchet.migration.confirm-tag-routing=true` on
the migration JVM after reviewing every worker's routing. This one-time acknowledgement is
required only when live tags must change. It does not override a collision, invalid tag, or
reserved marker check. Remove it after the upgrade. Existing archive tag display remains
unchanged. Roll back by restoring the native backup and old worker settings together.

The bundled SQL migrator runs the data rewrite and records completion in one transaction.
External SQL migration tools must substitute a transactional Java migration that calls
`JobTagMigration.migrateV2(connection)` at MySQL V030, PostgreSQL V024, Oracle V026, or
SQL Server V027. The raw versioned SQL rejects direct execution. Apply every earlier migration
in order, including the unchanged v1 callback if upgrading across it. The Java v2 callback
records `normalize-job-tags-v2` in `ratchet_upgrade_check`. Fresh installations with the
consolidated vendor schema already have the completion row.

For MongoDB, run the store initializer with writers stopped. It verifies both live collections
before rewriting tags. A restarted initializer can finish a partial rewrite and records
`normalize-job-tags-v2` only after verifying the live results. The manual MongoDB bootstrap
script can record this marker for an empty store. It requires the Java initializer for a
populated store that holds tags.

[tag-report]: ../concepts/persistence.md#preview-the-tag-migration

### Check recurring ids and interface annotations before 0.7.0

Three changes can affect an application that starts normally on 0.6.0:

- Startup fails when two enabled `@Recurring` methods share an id. Before, the last method
  registered replaced the other one. Give each method its own `id`. Check overloaded methods in
  particular, because they share the same default id.
- Jakarta EE and Quarkus now find `@Recurring` on interface methods, as Spring Boot and Micronaut
  already did. A method that was ignored until now starts to run. Remove the annotation, or set
  `enabled = false`, if you do not want that.
- If a bean replaces its superclass bean, an inherited method without an `id` now has one schedule,
  named after the replacement. Before, it had a second one, named after the superclass, so the
  method ran twice. The second schedule stays stored but does not fire.

If a method has no annotation of its own, an annotation on its superclass now wins over one on an
interface on every platform. Spring Boot and Micronaut used the interface before. If the two ids
differ, the schedule stored under the interface's id no longer fires. To keep it, put
`@Recurring` with that id on the method itself before you upgrade. See
[recurring ids and annotation placement](../api-reference/annotations.md#recurring-ids-and-annotation-placement).

At startup, each node logs the stored schedules that its own code does not declare. Another node can
still fire them, for example one with another version or application. Check that no running node
declares the id before you delete such a schedule. See
[Removing an `@Recurring` method](../concepts/scheduling.md#removing-an-recurring-method).

### Stop 0.6.x nodes before the first 0.7.0 node starts

A 0.6.x node deletes every stored `@Recurring` schedule that its own code does not declare, each time it
starts. From 0.7.0 on, nodes with different code can share a store without this.

### Check the orphan grace period in 0.7.0

Ratchet no longer starts if `ratchet.node.orphan-grace-seconds` is less than three times
`ratchet.node.heartbeat-interval-seconds`. The defaults, 60 and 10, are fine. If you set either
one, check both before you upgrade.

### Build the index for recurring runs in 0.7.0

Every SQL store gains the column `scheduler_recurring_job.overlap_policy`, in
`V032__recurring_overlap_policy.sql` on MySQL, V026 on PostgreSQL, V028 on Oracle and V029 on SQL
Server. Stored schedules get the value `ALLOW` and work as before. Use
[`SKIP`](../concepts/scheduling.md#overlapping-runs) only after the last node with an older version has
stopped, because older nodes ignore it.

The same migration builds the index `idx_job_recurring_terminal` on `scheduler_job` and then drops
`idx_job_recurring_master_id`, which the new index replaces. `scheduler_job` also holds finished jobs until
they are archived, so on a large installation the build takes time. Run it in a quiet window:

- The migrator runs the PostgreSQL and SQL Server scripts in one transaction each. Writes to `scheduler_job`
  and all access to `scheduler_recurring_job` wait until it commits.
- On Oracle, the index build blocks writes to `scheduler_job` while it runs. The DDL fails with ORA-00054
  if another transaction is writing to the table at that moment.
- MySQL builds the index online, while writes continue. At its start and end, the build waits for open
  transactions that have used the table, and new statements on the table wait behind it.

Running the script again is safe.

MongoDB gains the index `idx_job_recurring_master_status` on `scheduler_job`, which the store creates when it
starts. No index is removed. With `ratchet.schema.auto-migrate=false` on Spring Boot or Micronaut, a
node refuses to start without the new index. Running the store initializer, as the 0.7.0 upgrade asks
for on a populated database, creates it. To create it yourself before you start the node, run this in
`mongosh`:

```javascript
db.scheduler_job.createIndex(
  { recurring_master_id: 1, status: 1 },
  { name: "idx_job_recurring_master_status" }
);
```

### Make room for long tag lists in the archive in 0.7.0

`scheduler_job_archive.tags` holds all tags of a job, joined with commas. On the SQL stores it had room for
512 characters, so a job with more could never be archived. `V033__widen_archive_tags.sql` on MySQL, V027 on
PostgreSQL, V029 on Oracle and V030 on SQL Server give the column a type without that limit. Stored tags stay as
they are, and the next archive pass moves the jobs that did not fit before.

How long the archive is blocked depends on the database. Job submission and execution do not use this table. On a
large archive, run the migration in a quiet window, or purge old archive rows first:

- PostgreSQL only changes its catalog, under a short exclusive lock. The size of the table does not matter.
- MySQL and MariaDB copy the table. Reads continue, but archiving and purging wait until the copy is done. The copy
  needs about as much free disk space as the table. The new type, `MEDIUMTEXT`, holds 16 MB for each job. That is
  enough for more than 80,000 tags of the greatest length.
- SQL Server rewrites every row in one transaction and locks the table until it commits. In a test, 200,000 rows
  with 500 characters of tags took 9 seconds, wrote 665 MB of transaction log and tripled the size of the table.
  Rows with few tags cost much less. Rebuild the clustered index later to get the space back.
- Oracle cannot change the type in place. The script renames the old column, adds a `CLOB` column and copies the
  tags in parts of 5,000 rows, each with its own commit. In a test, 1,000,000 rows took 40 seconds. Archiving
  continues during the copy, but a row that is not copied yet shows no tags. Each change to the
  table needs a moment without open transactions on it, and the script tries for about a minute.

Running the script again is safe. On Oracle, it continues where it stopped. If it stopped between the rename and the new
column, archive reads and archive passes fail until you run it again. Jobs then stay in the job table, and no tags are lost.

On Oracle, the old column stays in the table as an unused column, because removing it rewrites every row. To get
the space back, run this in a quiet window:

```sql
ALTER TABLE scheduler_job_archive DROP UNUSED COLUMNS;
```

Two things can stop the migration or an older node:

- If you created an index on `tags`, drop it first on MySQL and SQL Server. On SQL Server, also drop statistics that
  you created on this column.
- On Oracle, an older node that validates its Hibernate mapping at startup (`ddl-auto=validate`) does not start after the
  migration. It expects `VARCHAR2` and finds `CLOB`. An older node that already runs can still archive jobs. On the other
  databases, validation in an older node accepts the new type.

### Rebuild the MongoDB batch index in 0.7.0

Batch recovery reads the open batches page by page in id order. On MongoDB, the index
`idx_batch_completion_processed` on `scheduler_batch` therefore gets `_id` as its second key. When the
store starts, it drops the old single-field index and builds the new one under the same name.
`scheduler_batch` keeps the record of every batch, including finished ones, so on a large installation
the build takes time. With `ratchet.schema.auto-migrate=false` on Spring Boot or Micronaut, a node refuses to
start while the old index is still there. To rebuild it yourself, run this in `mongosh`:

```javascript
db.scheduler_batch.dropIndex("idx_batch_completion_processed");
db.scheduler_batch.createIndex(
  { completion_processed: 1, _id: 1 },
  { name: "idx_batch_completion_processed" }
);
```

### Migrate stored job tags

With writers stopped, migrate one-off and recurring tags before registering recurring jobs or
restarting workers. SQL uses `V023__normalize_job_tags.sql` on MySQL, V021 on SQL Server and
V020 on PostgreSQL and Oracle. MongoDB records `normalize-job-tags-v1` in
`scheduler_store_migration`. The migration trims tags with Java `String.trim()`, lowercases with
`Locale.ROOT` and merges equivalent tags belonging to a single job or recurring master. A worker
requiring or excluding `GPU` then matches a job tagged `gpu`, including masters written by 0.5.0.

The bundled SQL migrator runs the Java data migration in the same transaction that records its
checksum. If you use an external SQL migration manager, apply the preceding vendor scripts first.
Replace the versioned SQL resource in your migration plan with a Java migration at that same version. Run
`run.ratchet.store.migration.JobTagMigration.migrate(connection)` from the 0.6.0 store-core JAR
on your migration tool's JDBC connection, with auto-commit disabled. Commit on success and roll
back on failure. Executing the raw SQL resource stops with an error that names the Java migration.
For Flyway, add a class named for the vendor version (for example,
`V020__NormalizeJobTags extends BaseJavaMigration` on PostgreSQL) to a scanned Flyway location.
Implement `migrate(Context context)` by calling `JobTagMigration.migrate(context.getConnection())`.
Let Flyway manage the transaction. For Liquibase, add a transactional changeSet in version order
with `<customChange class="your.package.NormalizeJobTags"/>`. Implement `CustomTaskChange.execute`
by passing `((JdbcConnection) database.getConnection()).getUnderlyingConnection()` to the same
method and propagating any `SQLException` as `CustomChangeException`. Keep subsequent changes
after this step. The [Spring consumer fixture](https://github.com/ratchet-run/ratchet/tree/main/integrations/ratchet-spring-boot/consumer-tests/sql/src/runtime/java/example/runtime/sql)
contains both complete adapters.

For a **new empty SQL database**, plain SQL initialization can load the vendor's canonical
`ddl/<vendor>-schema.sql` resource directly. For a **populated upgrade**, a plain SQL script
cannot execute the Java migration. Apply earlier versions, run the JDBC migration and record
its successful version in the same transaction, then apply later versions.

Use the Java migration for populated stores because native SQL case conversion differs by database
and language. If a normalized tag does not fit its column (for example, Oracle treats an empty
string as null, or lowercasing expands a tag beyond the column width), keep writers stopped.
Reconcile the job or master's tags and the corresponding worker filters to representable spellings
and rerun the migration.

For MongoDB, the supplied bootstrap script provisions an empty database. On a populated 0.5.0
database, run the store initializer with writers stopped so it migrates surviving one-off jobs
and recurring masters before recording the tag marker. Check the migration markers and indexes
before enabling validation-only startup. See the [collection setup procedure](./mongodb.md#collection-setup).

### Apply exact principal and extension comparisons

After the tag migration, apply MySQL V024 or SQL Server V022 before restarting workers. These
migrations make case and accents significant in caller principals, extension property keys and
values, and extension state namespaces. Allow time to rebuild the affected tables or indexes.
See the [MySQL migration details](./mysql.md#principal-and-extension-comparisons) and
[SQL Server migration details](./sqlserver.md#principal-and-extension-comparisons).

## Upgrade from 0.4.0 to 0.5.0

0.5.0 adds no schema migrations. SQL stores stay at `V008`, and MongoDB needs no new
initialization. Deploy matching API, engine, and store artifacts on every node.

Custom stores need no new contract methods, but 0.5.0 moves the schema metadata API and changes
some store-core members. See the [store TCK guide](/conformance/adopting-the-tck#store-core-upgrade-changes)
before rebuilding a custom store.

## Upgrade from 0.3.1 to 0.4.0

Moving from 0.3.1 to 0.4.0 introduces a permanent-idempotency ledger and atomic
completion/recurring store contracts. This transition requires a
**coordinated upgrade**. Stop all older writers and retention jobs before migrating; do not run
mixed versions against the migrated database. Older binaries can bypass the ledger and the new
atomic bookkeeping contracts even when their SQL remains syntactically compatible.

This coordinated shutdown applies to this storage-contract transition. Future releases can
support rolling upgrades when their schema and behavior remain compatible, with mixed-version
tests covering the supported source and target versions.

### Upgrade order

1. Back up the database and rehearse restore and migration against a copy.
2. Stop submissions from every producer. Drain running jobs, then stop all scheduler nodes,
   retention workers, and administrative processes that can write Ratchet data.
3. For MySQL, PostgreSQL, Oracle, and SQL Server, apply
   `V007__permanent_idempotency_keys.sql`, then `V008__priority_ordered_claim_index.sql`, through
   the configured migration mechanism before starting 0.4.0 workers. V007 backfills permanent
   reservations from surviving job rows; V008 adds the priority-ordered claim index. Use the
   updated canonical schema for new installations. Preserve the migration history; do not
   modify or rerun previously recorded migrations.
4. Deploy matching API, engine, and store artifacts everywhere. Custom stores must implement
   `JobTerminalStore.commitCompletion`, `RecurringJobStore.commitRecurringExecutions`,
   `RecurringJobStore.searchRecurring`, `RecurringJobStore.countRecurring`, and
   `JobCrudStore.findOriginalJobIdByIdempotencyKey` before starting.
   Lease-based recurring stores must also preserve opaque claim ownership through commit/release.
5. For MongoDB, start the first upgraded node while all older writers remain stopped. Initialization
   backfills permanent key reservations from surviving jobs. MongoDB must support transactions
   through a replica set or sharded deployment. Verify initialization succeeds before starting
   additional nodes and producers.
6. Verify normal submission, duplicate submission, execution, recurring scheduling, and batch/chain
   completion. Resume retention and producer traffic after these checks pass.

### Retention and historical limits

The `scheduler_idempotency_key` table or collection retains a minimal key, original job UUID, and
reservation timestamp. It is deliberately independent of job-history retention and has no cascading
foreign key. Do not purge its rows during normal archive cleanup. Its size grows with distinct keys,
including automatically generated keys.

A repeated key returns the original job UUID after job history is deleted; detailed history may no
longer exist. Concurrent submissions may still produce a duplicate-key exception for a losing
transaction. Retry in a fresh transaction to resolve the original UUID. Idempotency prevents a
second job from being created; execution retains Ratchet's at-least-once semantics.

Migration preserves keys on surviving job rows and all subsequent submissions. Keys already lost
through archival or deletion before this upgrade cannot be recovered from the database. Reconcile
external history separately if that historical guarantee is required.

### Version and database boundaries

Earlier MySQL/PostgreSQL compatibility tests with 0.1.1 establish common row-format readability,
not permission to use a mixed fleet with the new permanent-key or atomic-bookkeeping guarantees.
There is no mixed-version guarantee for 0.1.0; its identifier/schema conversion remains a separate,
stopped migration.

### Rollback boundary

Keep old binaries stopped after enabling the new contracts. Rolling back only the binaries would
allow writes that bypass permanent reservations. Use the rehearsed database-and-binary restore
procedure if rollback is necessary, accounting for any work performed since the backup.

## Related guides

- [Database Setup](/deployment/database-setup)
- [Clustering](/deployment/clustering)
