---
title: MySQL Deployment
description: Run Ratchet on MySQL 8+ or MariaDB. Covers schema setup, configuration, MariaDB snapshot isolation, schema design, performance tuning, monitoring, maintenance and backup.
---

# MySQL Deployment

Ratchet on MySQL 8+ and MariaDB.

## Prerequisites

- MySQL 8.0 or later, or MariaDB 10.11 or later (see [MariaDB](#mariadb))
- InnoDB storage engine (required for row-level locking)
- `utf8mb4` character set with `utf8mb4_unicode_ci` collation
- Default `REPEATABLE READ` or `READ COMMITTED` transaction isolation

## Principal and extension comparisons

V024 uses binary comparisons for caller principals on jobs, recurring masters and recurring
archives, extension property keys and values, and extension state namespaces. Exact case and
accents are significant. MySQL still ignores trailing spaces in equality comparisons. Review
applications that previously relied on a case-insensitive or accent-insensitive match. MySQL commits each table alteration separately. Keep writers stopped through all alterations
and retries.

## Key comparison

Migration V021 changes string-key columns to `utf8mb4_bin`. Keys that differ in case, accents,
Unicode composition or supplementary characters compare separately. MySQL still ignores trailing
spaces in equality comparisons. Free text retains its original collation. V024 covers principal and extension columns.

Stop application writers before upgrading. The migration matches job, recurring job and waiter
resource names to the spelling of the existing limit. It removes permits with a different spelling
because their identifier includes the old name. Jobs acquire a fresh permit on their next attempt.
Check execution targets, node IDs, lock names and signal keys for differences in spelling between
stored rows, worker configuration and callers before restarting.

The scheduler's recurring cancellation API compares existing tags using the same root-locale
lowercasing and trimming as new tags. This lets it cancel masters with tags saved before V021.
Direct store calls use the exact tag supplied by the caller.

## Tag guard cutover

V026 creates and seeds a MySQL-only table used to coordinate tag writes with terminal job
archiving. Older Ratchet versions do not use this table, so do not run old and new writers
together. Stop every old writer, scheduled archiving and direct archive calls, apply the
migration, start the new writers, then resume archiving. Keep archiving stopped during any direct
SQL maintenance of the tag table. The consolidated schema includes the same table and seed for new
databases.

The migration does not rewrite job or tag data, but you cannot roll back only the application.
Restore the database backup with the matching version, as described in
[Old nodes refuse a newer schema](./rolling-upgrades.md#old-nodes-refuse-a-newer-schema).

## Schema Setup

### Apply DDL

```bash
mysql -u ratchet -p ratchet < stores/ratchet-store-mysql/src/main/resources/ddl/mysql-schema.sql
```

Or copy into your migration tool:

```bash
cp mysql-schema.sql src/main/resources/db/migration/V1__ratchet_schema.sql
flyway migrate
```

### Verify Installation

```sql
SHOW TABLES LIKE 'scheduler_%';
SHOW TABLES LIKE 'ratchet_%';
```

You should see:
- `ratchet_schema_version`
- `scheduler_batch`
- `scheduler_batch_metrics`
- `scheduler_business_key_reservation`
- `scheduler_job`
- `scheduler_job_archive`
- `scheduler_job_execution`
- `scheduler_job_log`
- `scheduler_job_queue`
- `scheduler_job_tag`
- `scheduler_lock`
- `scheduler_node`
- `scheduler_recurring_job`
- `scheduler_recurring_job_archive`
- `scheduler_resource_limit`
- `scheduler_resource_permit`
- `scheduler_resource_waiter`
- `scheduler_workflow_condition`

## Configuration

### DataSource

Configure your data source for MySQL:

```xml
<!-- persistence.xml -->
<persistence-unit name="your-application-pu" transaction-type="JTA">
  <jta-data-source>java:/RatchetDS</jta-data-source>
  <mapping-file>META-INF/orm-mysql.xml</mapping-file>
  <class>run.ratchet.store.entity.JobEntity</class>
  <class>run.ratchet.store.entity.JobExecutionEntity</class>
  <class>run.ratchet.store.entity.ResourceLimitEntity</class>
  <class>run.ratchet.store.entity.BatchMetricsEntity</class>
  <class>run.ratchet.store.entity.WorkflowConditionEntity</class>
  <class>run.ratchet.store.entity.ArchivedJobEntity</class>
  <class>run.ratchet.store.entity.NodeEntity</class>
  <class>run.ratchet.store.entity.JobLogEntity</class>
  <class>run.ratchet.store.entity.ResourcePermitEntity</class>
  <class>run.ratchet.store.entity.BatchEntity</class>
  <class>run.ratchet.store.converter.InstantAttributeConverter</class>
  <class>run.ratchet.store.converter.JobPayloadConverter</class>
  <class>run.ratchet.store.converter.JobPriorityConverter</class>
  <class>run.ratchet.store.converter.JsonListConverter</class>
  <class>run.ratchet.store.converter.JsonMapConverter</class>
  <class>run.ratchet.store.converter.JsonObjectMapConverter</class>
  <exclude-unlisted-classes>true</exclude-unlisted-classes>
  <properties>
    <property name="hibernate.dialect" value="org.hibernate.dialect.MySQLDialect" />
  </properties>
</persistence-unit>
```

List Ratchet's six converter classes with the entities. The unit sets `exclude-unlisted-classes`, so EclipseLink (GlassFish, Payara and Open Liberty) refuses to deploy it if an entity uses a converter that is not listed. EclipseLink also needs `InstantAttributeConverter` to store `Instant` fields as timestamps. Hibernate accepts the same list.

The `mapping-file` line is required for non-Hibernate providers (EclipseLink,
OpenJPA, etc.). MySQL stores UUIDv7 IDs as `BINARY(16)`, and the mapping file
applies the store-local `UuidByteArrayConverter` so those providers bind UUID
fields as 16 bytes. Hibernate maps UUID to `BINARY(16)` natively on MySQL, and
Hibernate 6+ rejects an `AttributeConverter` on an `@Id` attribute; omit the
`<mapping-file>` line entirely when using Hibernate. PostgreSQL does not use
this mapping file.

The MySQL store does not require a fixed persistence-unit name. By default it uses the deployment's
unnamed `@PersistenceContext`. If your application has multiple persistence units, provide a CDI
alternative for `RatchetEntityManagerProvider`:

```java
@Dependent
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
public class RatchetPuProvider implements RatchetEntityManagerProvider {
  @PersistenceContext(unitName = "your-application-pu")
  EntityManager em;

  @Override
  public EntityManager getEntityManager() {
    return em;
  }
}
```

Make the provider `@Dependent` and keep it free of state and side effects. During startup, Ratchet may create and discard one instance to check that the server can already inject the persistence context. If the provider gets its `EntityManager` from another bean, make that bean `@Dependent` too. If a producer method creates the provider, leave the produced provider `@Dependent` and declare the method in a `@Dependent` class.

Or via WildFly CLI:

```bash
/subsystem=datasources/data-source=RatchetDS:add( \
    jndi-name=java:/RatchetDS, \
    driver-name=mysql, \
    connection-url=jdbc:mysql://localhost:3306/ratchet, \
    user-name=ratchet, \
    password=secret, \
    min-pool-size=5, \
    max-pool-size=20, \
    valid-connection-checker-class-name=org.jboss.jca.adapters.jdbc.extensions.mysql.MySQLValidConnectionChecker)
```

:::info MySQL isolation level
The MySQL store supports the server default, `REPEATABLE READ`, and `READ COMMITTED`.
No datasource isolation override is required. Existing `READ COMMITTED` configurations
remain supported.

Claims discover candidates without locking a range, then lock specific primary keys
and recheck eligibility. Resource-permit acquisition reads current permit state while
holding the resource lock, even if the caller already has an older transaction snapshot.
The startup check accepts both isolation levels; it still rejects unsupported levels
such as `SERIALIZABLE` by default.

Verify a live application connection with `SELECT @@SESSION.transaction_isolation;`.
:::

### MySQL-Specific Settings

Ratchet does not expose MySQL-only tuning flags. Use the shared scheduler settings instead:

- `RatchetOptions.polling().batchSize()`
- `RatchetOptions.polling().minDelayMs()`
- `RatchetOptions.polling().maxDelayMs()`
- `RatchetOptions.execution().maxConcurrency("SINGLE", ...)`
- `RatchetOptions.maintenance().jobRetentionDays()`

## MariaDB

MariaDB uses the MySQL store. Ratchet's tests run the whole MySQL store suite on MariaDB 10.11
and 12.3, with the default server settings and MariaDB Connector/J. With Hibernate, set
`hibernate.type.preferred_uuid_jdbc_type=BINARY` so that UUIDs match Ratchet's binary columns.

The application server tests also run on MariaDB 12.3 with its default settings, in two setups:

- WildFly with Hibernate, MySQL Connector/J and a connection pool at READ COMMITTED.
- GlassFish with EclipseLink, MariaDB Connector/J and a connection pool at REPEATABLE READ, MariaDB's
  default level. At this level a Ratchet statement without the hint can fail with error 1020.

Both runs read the server's general log and check that every statement in which Ratchet changes or
locks rows carries the hint described in [Snapshot isolation](#snapshot-isolation).

MySQL Connector/J cannot read the reserved words of MariaDB 11 and later, so Hibernate cannot
detect the dialect. The WildFly run sets `hibernate.dialect=org.hibernate.dialect.MariaDBDialect`,
and you need the same setting if you use MySQL Connector/J with Hibernate on MariaDB 11 or later.

MariaDB Connector/J refuses a `jdbc:mysql:` URL unless the URL sets `permitMysqlScheme`, so the
GlassFish run uses a `jdbc:mariadb:` URL and the data source class
`org.mariadb.jdbc.MariaDbDataSource`. With this driver EclipseLink detects MariaDB and needs no
extra setting.

MariaDB 11.6.2 and later, including 11.8 and 12.3, need Ratchet 0.7.0 or later. Earlier Ratchet
versions do not turn off the snapshot isolation check described below, so their statements can
fail with error 1020 under the server's default settings.

### Snapshot isolation

MariaDB 11.6.2 and later, including 11.8 and 12, turn the server setting
`innodb_snapshot_isolation` on by default. A statement that locks or changes a row then fails
with error 1020 ("Record has changed since last read") if another transaction changed that row
after the statement's transaction first read data.

Ratchet supports MariaDB's default snapshot isolation. You do not change any server setting. The
server keeps it on for your own statements. Ratchet switches the check off only for its own
statements on its own tables, as it does on MySQL 8 and older MariaDB, where the check does not
exist. Ratchet's correctness there rests on row locks and compare-and-set updates, not on error
1020. If your transaction reads data and then changes a row another transaction changed, MariaDB
can still fail your statement with 1020. Ratchet reports that as a transient error, and you retry
the transaction.

When the store starts, it reads the session variables. If the server has
`innodb_snapshot_isolation`, whatever its value, Ratchet starts each SQL statement that it writes
itself with this comment. That covers every Ratchet statement that locks or changes rows.

```sql
/*M! SET STATEMENT innodb_snapshot_isolation=OFF FOR */
```

MariaDB runs the statement with the check off and then restores the session value. MySQL ignores
the comment. When a store instance starts on a server that has the variable,
`MysqlSqlDialectProvider` logs one INFO line that gives the server value and says whether the hint
is on or off.

| Property | Environment variable | Default |
|----------|----------------------|---------|
| `ratchet.mariadb.snapshot-isolation-hint` | `RATCHET_MARIADB_SNAPSHOT_ISOLATION_HINT` | `true` |

In code, use `RatchetOptions.builder().store(s -> s.mariadbSnapshotIsolationHint(false))`. Turn
the hint off only if something between Ratchet and the server cannot handle the comment. Ratchet
still works without it: its statements then keep the server setting, and Ratchet reports each
error 1020 as `RatchetTransientStoreException`. Background work, such as claiming and recovery,
tries again later. Under load on MariaDB 11.6.2 and later, expect many more failed claims and
retries.

### Your own transaction

A Ratchet call inside your transaction does not fail because of snapshot isolation, because
Ratchet's statements run with the check off. Your own statements keep the server setting, so two
cases can still end your transaction with error 1020:

- Your transaction reads data, and later one of your statements locks or changes a row that
  another transaction changed after that read. A Ratchet call that reads counts as a read here.
  For example, looking up a job through Ratchet's API can start the snapshot of your
  transaction.
- Your persistence provider writes your pending entity changes just before a Ratchet statement
  runs, and that write fails with 1020. The error comes from your change, but it reaches you from
  the Ratchet call as `RatchetTransientStoreException`.

In both cases MariaDB rolls back the whole transaction. Retry the transaction from the start.

### Replicas and clusters

With `binlog_format` set to `STATEMENT` or `MIXED` (MariaDB's default is `MIXED`), the binary log
keeps the comment, and replicas run Ratchet's statements with it. A server that does not have
`innodb_snapshot_isolation`, such as MariaDB 10.11.7 or earlier, rejects such a statement with
error 1193 ("Unknown system variable"), and replication stops. Do not run a replica on an older
MariaDB version than its primary. In a rolling upgrade, upgrade the replicas first.

The same error appears if Ratchet's connections can reach servers of different versions, for
example through a load balancer during a rolling upgrade of a Galera cluster. The store logs a
warning the first time a statement fails with error 1193 because of the hint.

### Proxies

Ratchet has not been tested behind ProxySQL or MaxScale. Every Ratchet statement starts with the
comment, so a proxy rule that matches the raw statement text by its first word, such as `^SELECT`
to send reads to replicas, does not match them. A proxy that sends a Ratchet statement to a server without
`innodb_snapshot_isolation` makes it fail with error 1193.

## Schema Design

### Primary Tables

| Table | Purpose |
|-------|---------|
| `scheduler_job` | Cold job metadata, payload, and terminal state |
| `scheduler_job_execution` | Per-attempt execution history with timing and errors |
| `scheduler_job_archive` | Archived completed/failed/canceled jobs |
| `scheduler_batch` | Batch progress tracking |

### MySQL-Specific Features

The MySQL schema uses several MySQL-specific features:

- ENUM types for `status`, `job_type`, `backoff_policy`, and `level` columns
- BINARY(16) UUIDv7 identifiers for every primary and foreign key that refers to a job, batch, execution, log, archive, resource permit, or workflow row
- JSON columns for `payload`, `params`, `job_result`, and `mdc`
- `GENERATED ALWAYS AS ... STORED` columns to extract `target_class` and `method_name` from payload JSON
- A reservation table for active business-key uniqueness without keeping terminal rows hot
- Optional operator views in `ddl/views/vw_jobs.sql` that expose binary UUIDs as hyphenated strings via `BIN_TO_UUID(col)` without MySQL's UUIDv1 swap flag

### Key Indexes

The schema includes optimized indexes for the polling query:

```sql
-- Executable claim path on scheduler_job_queue
INDEX idx_claim_executable (status, job_type, scheduled_time, priority, job_id)

-- Orphan recovery
INDEX idx_queue_orphan (status, picked_at, picked_by)

-- recurring-master scheduling
INDEX idx_rec_claim (is_paused, next_fire)
```

## Performance Tuning

### InnoDB Buffer Pool

Size the InnoDB buffer pool to 70-80% of available RAM:

```ini
[mysqld]
innodb_buffer_pool_size = 8G
innodb_buffer_pool_instances = 8
```

### Redo Log Size

Larger redo logs improve write throughput:

```ini
[mysqld]
innodb_log_file_size = 1G
```

### Max Connections

Ensure MySQL allows enough connections for your connection pool:

```ini
[mysqld]
max_connections = 200
```

### Transaction Isolation

Upgrade older Ratchet builds that reject `REPEATABLE READ` before removing existing
isolation overrides; disabling their startup check does not add support.

No server-wide isolation change is needed. Both `REPEATABLE READ` and `READ COMMITTED`
are supported. Choose the isolation level for the application's transaction semantics;
compare throughput with the same workload before choosing either for performance.

Check the effective value from an application connection:

```sql
SELECT @@SESSION.transaction_isolation;
```

## Monitoring

### Monitor Job Queue Depth

```sql
-- PENDING is live state on scheduler_job_queue (the row is deleted at terminal).
SELECT COUNT(*) AS pending_jobs
FROM scheduler_job_queue
WHERE status = 'PENDING';
```

### Failed Job Trends

```sql
SELECT DATE(archived_at) AS date, COUNT(*) AS failures
FROM scheduler_job_archive
WHERE final_status = 'FAILED'
  AND archived_at >= DATE_SUB(NOW(), INTERVAL 7 DAY)
GROUP BY DATE(archived_at)
ORDER BY date DESC;
```

### Job Execution Performance

```sql
SELECT
  AVG(duration_ms) AS avg_duration_ms,
  MAX(duration_ms) AS max_duration_ms
FROM scheduler_job_execution
WHERE started_at >= DATE_SUB(NOW(), INTERVAL 1 DAY)
  AND status = 'SUCCEEDED';
```

### Active Nodes

```sql
SELECT node_id, heartbeat_ts, started_at
FROM scheduler_node
WHERE heartbeat_ts > DATE_SUB(NOW(), INTERVAL 30 SECOND)
ORDER BY started_at;
```

## Maintenance

### Cleanup Old Jobs

Ratchet automatically archives completed jobs based on the `RATCHET_JOB_RETENTION_DAYS` setting. To manually clean up:

```sql
DELETE FROM scheduler_job_archive
WHERE archived_at < DATE_SUB(NOW(), INTERVAL 90 DAY);
```

### Rebuild Indexes

Periodically optimize tables for better query performance:

```sql
OPTIMIZE TABLE scheduler_job;
OPTIMIZE TABLE scheduler_job_execution;
OPTIMIZE TABLE scheduler_job_archive;
```

## Backup & Recovery

### Backup Strategy

Use MySQL's native backup tools:

```bash
mysqldump -u root -p ratchet > ratchet-backup.sql
```

Or with Percona XtraBackup for online backups:

```bash
xtrabackup --backup --target-dir=/backup
```

### Recovery

```bash
mysql -u root -p ratchet < ratchet-backup.sql
```

## See Also

- [Read-only databases](/concepts/persistence#read-only-databases) after a failover
- [PostgreSQL Deployment](/deployment/postgresql)
- [Database Setup](/deployment/database-setup)
- [Runtime setup](/deployment/installation)
