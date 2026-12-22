---
title: SQL Server Deployment
description: Run Ratchet on Microsoft SQL Server 2022. Covers prerequisites, schema setup, configuration, T-SQL dialect notes and schema auto-migration.
---

# SQL Server Deployment

Ratchet on Microsoft SQL Server 2022.

## Prerequisites

- SQL Server 2022 or later. The claim path orders by effective priority with `GREATEST`, a function that arrived in SQL Server 2022, so earlier engines (including the SQL Server 2019-based Azure SQL Edge) do not pass the claim contracts.
- `READ_COMMITTED_SNAPSHOT` enabled on the Ratchet database (see [Row-versioning](#row-versioning-is-required)). Ratchet's claim path assumes the non-blocking read semantics of an MVCC engine; SQL Server's default lock-based `READ COMMITTED` takes shared read locks and deadlocks concurrent claim/cancel paths without it.
- The Microsoft JDBC driver (`mssql-jdbc`). Ratchet does not bundle it: the store keeps it test-scoped so you control the driver version, and you supply your own at runtime. Add it to your application or server module path.
- `sqlcmd` (or Azure Data Studio / SSMS) to apply the schema.

## Principal and extension comparisons

V022 uses binary comparisons for caller principals on jobs, recurring masters and recurring
archives, extension property keys and values, and extension state namespaces. Exact case and
accents are significant. SQL Server still ignores trailing spaces in equality comparisons. Review
applications that previously relied on a case-insensitive or accent-insensitive match. The migrator rebuilds
the extension indexes and constraints in the same transaction. It preserves the code page of each `VARCHAR` column.

## Schema setup

### Create the database with row-versioning

```sql
CREATE DATABASE ratchet;
ALTER DATABASE ratchet SET READ_COMMITTED_SNAPSHOT ON;
ALTER DATABASE ratchet SET ALLOW_SNAPSHOT_ISOLATION ON;
```

### Apply DDL

```bash
sqlcmd -S localhost,1433 -U ratchet -P 'secret' -d ratchet -C \
  -i stores/ratchet-store-sqlserver/src/main/resources/ddl/sqlserver-schema.sql

# Or extract from the JAR
jar xf ratchet-store-sqlserver-0.6.1.jar ddl/sqlserver-schema.sql
sqlcmd -S localhost,1433 -U ratchet -P 'secret' -d ratchet -C -i ddl/sqlserver-schema.sql
```

Or copy it into your migration tool's versioned scripts:

```bash
cp ddl/sqlserver-schema.sql src/main/resources/db/migration/V1__ratchet_schema.sql
flyway migrate
```

### Verify installation

```sql
SELECT name FROM sys.tables WHERE name LIKE 'scheduler_%' ORDER BY name;
```

You should see the same core tables as the other SQL stores: `scheduler_job`, `scheduler_job_queue`, `scheduler_business_key_reservation`, `scheduler_job_tag`, `scheduler_job_execution`, `scheduler_job_log`, `scheduler_job_archive`, `scheduler_batch`, `scheduler_batch_metrics`, `scheduler_node`, `scheduler_lock`, `scheduler_resource_limit`, `scheduler_resource_permit`, `scheduler_resource_waiter`, `scheduler_workflow_condition`, `scheduler_recurring_job`, and `scheduler_recurring_job_archive`, plus the `ratchet_schema_version` ledger.

## Configuration

### DataSource

Point a JTA data source at your SQL Server instance and list the Ratchet entities in your persistence unit:

```xml
<!-- persistence.xml -->
<persistence-unit name="your-application-pu" transaction-type="JTA">
  <jta-data-source>java:/RatchetDS</jta-data-source>
  <!-- EclipseLink (and other non-Hibernate providers): round-trip UUIDs through the BINARY(16)
       converter so every provider writes the same canonical big-endian bytes. Omit on Hibernate,
       which rejects an AttributeConverter on an @Id attribute; use the Hibernate property below
       instead. -->
  <mapping-file>META-INF/orm-sqlserver.xml</mapping-file>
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
    <!-- Hibernate only (no-op elsewhere): the timestamp columns hold UTC wall-clock, so keep the
         JDBC session in UTC. -->
    <property name="hibernate.jdbc.time_zone" value="UTC" />
    <!-- Hibernate only: keep UUID binds in the same canonical BINARY(16) byte order as Ratchet's
         native SQL writes. Without this, SQL Server UNIQUEIDENTIFIER byte ordering can break FK
         checks between JPA-managed audit rows and native-written job rows. -->
    <property name="hibernate.type.preferred_uuid_jdbc_type" value="BINARY" />
  </properties>
</persistence-unit>
```

List Ratchet's six converter classes with the entities. The unit sets `exclude-unlisted-classes`, so EclipseLink (GlassFish, Payara and Open Liberty) refuses to deploy it if an entity uses a converter that is not listed. EclipseLink also needs `InstantAttributeConverter` to store `Instant` fields as timestamps. Hibernate accepts the same list.

The SQL Server store does not require a fixed persistence-unit name. If your application has multiple persistence units, provide a CDI alternative for `RatchetEntityManagerProvider` the same way the [PostgreSQL guide](/deployment/postgresql#datasource) shows.

### WildFly CLI

Register the driver as a module pointing at your `mssql-jdbc.jar`, then add the data source:

```bash
/subsystem=datasources/jdbc-driver=sqlserver:add( \
    driver-name=sqlserver, \
    driver-module-name=com.microsoft.sqlserver, \
    driver-class-name=com.microsoft.sqlserver.jdbc.SQLServerDriver)

/subsystem=datasources/data-source=RatchetDS:add( \
    jndi-name=java:/RatchetDS, \
    driver-name=sqlserver, \
    connection-url=jdbc:sqlserver://localhost:1433;databaseName=ratchet;encrypt=true;trustServerCertificate=true, \
    user-name=ratchet, \
    password=secret, \
    min-pool-size=5, \
    max-pool-size=20, \
    transaction-isolation=TRANSACTION_READ_COMMITTED)
```

### Open Liberty isolation level

Open Liberty's SQL Server data-store helper overrides an unset data source to `TRANSACTION_REPEATABLE_READ`. Under that default Ratchet's startup isolation check fails, so pin the level explicitly:

```xml
<dataSource id="RatchetDS" jndiName="jdbc/RatchetDS" transactional="true"
            isolationLevel="TRANSACTION_READ_COMMITTED">
  ...
</dataSource>
```

WildFly sets the level during datasource setup, and GlassFish and Payara default SQL Server to `READ COMMITTED`, so no extra configuration is needed there.

### Connection string

```
jdbc:sqlserver://localhost:1433;databaseName=ratchet;encrypt=true;trustServerCertificate=true
```

`mssql-jdbc` 12+ encrypts connections by default. Use a properly trusted certificate in production; `trustServerCertificate=true` accepts a self-signed certificate for local development only.

## Dialect notes

The SQL Server store keeps the same data model as the MySQL and PostgreSQL stores; the differences are in how columns are typed and how the claim path is expressed.

### Row-versioning is required

The Ratchet database must have `READ_COMMITTED_SNAPSHOT ON`. SQL Server's default lock-based `READ COMMITTED` takes shared read locks — unlike the MVCC PostgreSQL and MySQL engines Ratchet targets — so concurrent claim and cancel paths deadlock. Row-versioning snapshot reads restore the non-blocking semantics the store assumes. At startup, the store checks both the session's `READ COMMITTED` isolation level and the current database's `READ_COMMITTED_SNAPSHOT` setting. `isolationCheckMode` applies to both checks: `FAIL` (the default) rejects a detected mismatch, `WARN` logs it and continues, and `DISABLE` skips the probes; a probe that cannot detect its value is logged at debug level and skipped.

### UUIDs as BINARY(16)

Job identifiers are time-ordered UUIDv7 values stored as `BINARY(16)` holding the canonical big-endian bytes, **not** the native `UNIQUEIDENTIFIER` type. `UNIQUEIDENTIFIER` uses .NET-Guid mixed-endian storage that EclipseLink 5.0 (the GlassFish 8 / EE 11 reference implementation) reads byte-swapped from native queries; raw bytes read identically across every provider. On EclipseLink the `orm-sqlserver.xml` mapping routes UUIDs through `UuidByteArrayConverter`; on Hibernate set `hibernate.type.preferred_uuid_jdbc_type=BINARY` so UUID fields use the same canonical byte order as Ratchet's native SQL writes. See the [store README](https://github.com/ratchet-run/ratchet/blob/main/stores/ratchet-store-sqlserver/README.md) for how to query the binary IDs by hand with `0x` hex literals.

### JSON payloads as NVARCHAR(MAX)

Payloads and other JSON columns are `NVARCHAR(MAX)`: SQL Server JSON is text plus the `JSON_VALUE`/`OPENJSON` functions rather than a stored type. The indexed `target_class` and `method_name` columns are `PERSISTED` computed columns over `JSON_VALUE(...)` cast to a bounded `VARCHAR`, because SQL Server cannot index `NVARCHAR(MAX)` directly.

### Unicode job property values (V024)

Stop writers and apply V024 before starting the updated SQL Server store. It converts existing job
property values to `NVARCHAR(1024)`, preserving the text still present in the database. Values
already replaced with question marks or approximated by the old code page require a copy of the
original data to restore. The property key keeps its existing encoding and collation.

The lookup index uses the first 512 UTF-16 units of the value and the 255-byte property key, for
a maximum declared key width of 1,279 bytes. The index includes the full value, so SQL Server can seek
the prefix and compare the full value under the binary collation. Like other SQL Server
equality comparisons, trailing spaces are ignored. Allow space and a maintenance window for the
column conversion and index rebuild. V024 recreates dependent user statistics. If another
index or schema-bound object uses the value column, review that dependency before migrating.

### Unicode keys and migration V018

V018 converts caller keys, node identifiers and configured free text to bounded `NVARCHAR`.
Business keys use `NVARCHAR(255)` in live, reservation, archive and outbox tables. Other
converted columns keep their character limits. Enum and machine-format columns remain
`VARCHAR`; `job_type` keeps its parameter casts for indexed claim queries. At V018, indexed job
properties also remain `VARCHAR`: an `NVARCHAR` `(property_key, value)` index would need
2,558 bytes, exceeding SQL Server's 1,700-byte limit.

Stop writers and apply V018 before starting the updated store. The migration checks all
seven business-key tables first and fails with the table name if a key exceeds 255
characters, including trailing spaces. It rebuilds dependent indexes and key constraints,
so allow a maintenance window for large tables. Key columns use `Latin1_General_100_BIN2`. Keys are case- and accent-sensitive and compare by binary value. Like every SQL Server
collation, it ignores trailing spaces in `=` comparisons, so `k` and `k ` are the same key.
The RI trims business keys, idempotency keys, resource names, awaited signal keys and tags.
Free-text columns keep their existing collation, normally the database collation. Values SQL Server already changed to `?` or an unaccented letter
cannot be restored by this migration.

The Spring Boot SQL consumer lane validates Ratchet entities as well as consumer entities.
Hibernate treats `VARCHAR`, `NVARCHAR` and their long variants as equivalent during schema
type validation; this also accommodates existing `NVARCHAR(MAX)` String columns. No global
nationalized-string setting or entity mapping change is required.

#### Upgrading an existing database

V018 changes key columns from `VARCHAR` with case-insensitive comparison to `NVARCHAR`
with `Latin1_General_100_BIN2`. Before converting, it rewrites job, recurring job and waiter
resource names to the matching resource limit's spelling. It removes leftover permits whose
resource names match a limit only under the old collation. Permit ids depend on the original
resource name, so renaming those permits would prevent their release. Jobs take new permits
on their next attempt. Resource names without a matching limit stay unchanged.

Check keys whose other side lives outside the database before upgrading. The migration
cannot reconcile worker configuration or future caller input:

- Execution targets: a job whose target differs only in case from every worker's configured
  target is never claimed, and nothing reports it.
- Signal keys: a signal sent with different case no longer wakes the job.
- Idempotency keys: a retry with a differently cased key now creates a second job.
- Partition set keys, lock names and node ids must match their callers' spelling.

Use these read-only queries to inventory targets and awaited signals. The queue contains
non-terminal jobs with status `PENDING`, `RUNNING`, `PAUSED` or `WAITING`.

```sql
SELECT DISTINCT execution_target COLLATE Latin1_General_100_BIN2 AS execution_target
FROM scheduler_job_queue
WHERE status IN ('PENDING', 'RUNNING', 'PAUSED', 'WAITING');

SELECT DISTINCT execution_target COLLATE Latin1_General_100_BIN2 AS execution_target
FROM scheduler_recurring_job;

SELECT DISTINCT signal_key COLLATE Latin1_General_100_BIN2 AS signal_key
FROM scheduler_job_queue
WHERE status = 'WAITING' AND signal_key IS NOT NULL;
```

### Time zone

Timestamp columns are zoneless `DATETIME2(6)` holding UTC wall-clock, and the claim path compares them against `SYSUTCDATETIME()`. `mssql-jdbc` binds `java.sql.Timestamp` to `DATETIME2` using the JVM's default zone, so run the application JVM in UTC (or set `hibernate.jdbc.time_zone=UTC` on Hibernate). A non-UTC JVM shifts stored timestamps and stalls claims.

### Effective-priority claim (SQL Server 2022+)

The claim selects due rows with `WITH (UPDLOCK, READPAST, ROWLOCK)` so concurrent claimers skip already-locked rows, ordered by an effective priority that boosts overdue jobs with `GREATEST`. `GREATEST` is a SQL Server 2022 function — this is why 2022 is the floor. Upserts (resource limits, workflow conditions, the version ledger) use `MERGE`.

## Auto-migration

Like the other SQL stores, the bundled startup migrator supports SQL Server. Set `ratchet.schema.auto-migrate=true` (and supply a `DataSource`) and Ratchet applies the bundled DDL during startup. The migration lock is a session-scoped `sp_getapplock` (`@LockOwner = 'Session'`), which is tied to the connection rather than a transaction and so survives the migrator's per-script commits **without** a dedicated lock connection — a single-connection pool is sufficient. A second migrator that cannot acquire the lock within 30 seconds fails loudly. See [Database Setup](/deployment/database-setup#auto-migration).

## See also

- [Read-only databases](/concepts/persistence#read-only-databases) after a failover
- [PostgreSQL Deployment](/deployment/postgresql)
- [Oracle Deployment](/deployment/oracle)
- [Database Setup](/deployment/database-setup)
- [Runtime setup](/deployment/installation)
