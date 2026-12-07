/*
 * Copyright 2026 Ratchet Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package run.ratchet.store.sqlserver;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
import java.util.List;
import java.util.function.Consumer;
import org.jboss.logging.Logger;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptions.IsolationCheckMode;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.migration.SqlStoredKeyCheck;
import run.ratchet.store.sql.IsolationCheck;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlDialectProvider;
import run.ratchet.store.sql.SqlExtensionOperations;
import run.ratchet.store.sql.SqlJobCountOperations;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.sql.SqlJobLifecycleOperations;
import run.ratchet.store.sql.SqlJobReadOperations;
import run.ratchet.store.sql.SqlOperations;
import run.ratchet.store.sql.SqlPartitionOperations;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;

/**
 * Creates the Sqlserver operations and supplies its database-specific startup and payload
 * statements.
 */
public final class SqlserverSqlDialectProvider implements SqlDialectProvider {
  static final String STARTUP_PROBE_SQL =
      """
      SELECT CASE transaction_isolation_level
               WHEN 0 THEN 'unspecified' WHEN 1 THEN 'read uncommitted'
               WHEN 2 THEN 'read committed' WHEN 3 THEN 'repeatable read'
               WHEN 4 THEN 'serializable' WHEN 5 THEN 'snapshot' END,
             (SELECT CASE is_read_committed_snapshot_on WHEN 1 THEN 'on' ELSE 'off' END
              FROM sys.databases WHERE name = DB_NAME())
      FROM sys.dm_exec_sessions WHERE session_id = @@SPID
      """;

  private static final Logger log =
      Logger.getLogger("run.ratchet.store.sqlserver.SqlserverJobStoreImpl");

  @Override
  public SqlDialectCodec codec() {
    return SqlDialectCodec.SQLSERVER;
  }

  @Override
  public void checkIsolation(EntityManager em, RatchetOptions options) {
    IsolationCheckMode mode = options.store().isolationCheckMode();
    Object[] settings = null;
    if (mode != IsolationCheckMode.DISABLE) {
      try {
        // OpenLiberty leaks a JTA transaction when this @PostConstruct runs two native queries.
        settings = (Object[]) NativeQueries.create(em, STARTUP_PROBE_SQL).getSingleResult();
      } catch (PersistenceException | IllegalStateException e) {
        log.debug("Could not check SQL Server startup settings", e);
      }
    }
    IsolationCheck.verifyValue(
        "SQL Server session isolation",
        "SQL Server isolation level",
        settings == null ? null : settings[0],
        List.of("read committed"),
        "SERIALIZABLE, REPEATABLE READ, and SNAPSHOT isolation surface error 1205 deadlock victims"
            + " on concurrent job claims, which Ratchet's claim loop does not retry. Ratchet's SQL"
            + " Server store relies on READ COMMITTED (the engine default; with"
            + " READ_COMMITTED_SNAPSHOT ON it still reports level 2). Clear any connection-pool"
            + " isolation override that raises the level.",
        mode);
    IsolationCheck.verifyValue(
        "SQL Server READ_COMMITTED_SNAPSHOT",
        "SQL Server READ_COMMITTED_SNAPSHOT",
        settings == null ? null : settings[1],
        List.of("on"),
        "Lock-based READ COMMITTED takes shared read locks and causes lock waits and deadlocks"
            + " in concurrent claim, cancel, and orphan-scan paths. Run ALTER DATABASE [<db>] SET"
            + " READ_COMMITTED_SNAPSHOT ON (replace <db> with the Ratchet database name). This"
            + " requires exclusive access; use a quiet moment or append WITH ROLLBACK IMMEDIATE"
            + " to disconnect other sessions and roll back their transactions. See the SQL Server"
            + " deployment guide section 'Row-versioning is required'.",
        mode);
  }

  @Override
  public void validateStoredKeys(EntityManager em) {
    SqlStoredKeyCheck.validateOnce(em, SqlStoredKeyCheck.Dialect.SQLSERVER);
  }

  @Override
  public void writeDependencyPayload(
      EntityManager em, JobCompletionPlan.DependencyTransition dependency) {
    NativeQueries.create(
            em,
            """
            UPDATE scheduler_job SET row_version = row_version + 1, payload = ?, encryption_key_id = ? WHERE job_id = ?
            """)
        .setParameter(1, dependency.payload())
        .setParameter(2, dependency.encryptionKeyId())
        .setParameter(3, UuidByteArrayConverter.toBytes(dependency.jobId()))
        .executeUpdate();
  }

  static SqlJobReadOperations reads(SqlserverStoreContext ctx, SqlserverTagOperations tags) {
    return new SqlJobReadOperations(
        ctx,
        SqlDialectCodec.SQLSERVER,
        SqlserverJobRowMapper.hydrationSelect(),
        SqlserverJobRowMapper::hydrate,
        tags::hydrateTagsSingle,
        tags::hydrateTagsBatch);
  }

  @Override
  public SqlOperations operations(
      EntityManager em,
      RatchetOptions options,
      MetricsCollector metricsCollector,
      Consumer<List<JobEntity>> insertChildren) {
    var ctx =
        new SqlserverStoreContext(
            em, metricsCollector, options.store().priorityBoostIntervalMinutes());
    var reservations = new SqlserverBusinessKeyReservations(ctx);
    var tags = new SqlserverTagOperations(ctx);
    SqlJobReadOperations reads = reads(ctx, tags);
    SqlserverJobDeleteOperations deletes = new SqlserverJobDeleteOperations(ctx, reservations);
    var jobs =
        new SqlJobCrudOperations(
            reads,
            new SqlJobCountOperations(new SqlserverCountScalars(ctx)),
            deletes,
            new SqlserverJobWriteOperations(ctx, reservations, tags),
            tags);
    var query = new SqlserverJobQueryOperations(ctx, tags);
    var batches = new SqlserverBatchOperations(ctx);
    var partitions = new SqlPartitionOperations(ctx, SqlDialectCodec.SQLSERVER, jobs, batches);
    var claims = new SqlserverJobClaimOperations(ctx, reads);
    var lifecycle =
        new SqlJobLifecycleOperations(
            new SqlserverJobStatusTransitions(ctx),
            new SqlserverJobTerminalOperations(ctx, reservations, batches),
            new SqlserverJobRecurringAndResetOperations(ctx, reservations),
            query);
    var nodeLocks = SqlserverNodeLockOperations.create(ctx);
    var archives = new SqlserverArchiveOperations(ctx, reads, deletes);
    var auxiliary = new SqlserverAuxiliaryOperations(ctx);
    var signals = SqlserverSignalOperations.create(ctx);
    var recurringJobs =
        new SqlserverRecurringJobOperations(ctx, reservations, tags, insertChildren);
    var extensions = new SqlExtensionOperations(new SqlserverExtensionOperations(ctx));
    return new SqlOperations(
        jobs,
        query,
        claims,
        lifecycle,
        partitions,
        batches,
        nodeLocks,
        archives,
        auxiliary,
        tags,
        signals,
        recurringJobs,
        extensions);
  }
}
