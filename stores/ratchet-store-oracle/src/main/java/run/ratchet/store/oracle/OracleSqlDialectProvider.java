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
package run.ratchet.store.oracle;

import jakarta.persistence.EntityManager;
import java.util.List;
import java.util.function.Consumer;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SqlStoredKeyCheck;
import run.ratchet.store.oracle.converter.UuidRawConverter;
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

/**
 * Creates the Oracle operations and supplies its database-specific startup and payload statements.
 */
public final class OracleSqlDialectProvider implements SqlDialectProvider {
  @Override
  public SqlDialectCodec codec() {
    return SqlDialectCodec.ORACLE;
  }

  @Override
  public void checkIsolation(EntityManager em, RatchetOptions options) {
    // Oracle exposes no privilege-free way to read the current session isolation level outside an
    // active transaction: USERENV has no ISOLATION_LEVEL attribute (ORA-02003), and the
    // v$transaction route needs both a live transaction and a v$ grant the runtime account may not
    // hold. Oracle also defaults to READ COMMITTED and offers no REPEATABLE READ level, so it has
    // none of the gap-lock foot-gun the MySQL/PostgreSQL checks guard against. Probing anyway is
    // actively harmful here: a failing isolation SELECT marks the ambient JTA transaction
    // rollback-only (transaction attributes do not apply to a @PostConstruct
    // lifecycle callback), which then derails the first store write after startup — e.g. the
    // @Recurring master INSERT fails with STATUS_MARKED_ROLLBACK. Pass no probe query so the shared
    // check degrades to a safe skip; isolation stays pinned through the datasource and
    // connection-pool configuration.
    IsolationCheck.verifyReadCommitted(
        em,
        "Oracle",
        List.of(),
        "READ COMMITTED",
        "Set transaction-isolation=TRANSACTION_READ_COMMITTED on the datasource (Oracle's default)"
            + " or configure the connection pool to use JDBC TRANSACTION_READ_COMMITTED.",
        options.store().isolationCheckMode());
  }

  @Override
  public void validateStoredKeys(EntityManager em) {
    String charset =
        (String)
            NativeQueries.create(
                    em,
                    "SELECT value FROM nls_database_parameters WHERE parameter ="
                        + " 'NLS_CHARACTERSET'")
                .getSingleResult();
    if (!"AL32UTF8".equals(charset)) {
      throw new SchemaMigrationException(
          "Ratchet scheduler keys require AL32UTF8. Current database character set: " + charset);
    }
    SqlStoredKeyCheck.validateOnce(em, SqlStoredKeyCheck.Dialect.ORACLE);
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
        .setParameter(3, UuidRawConverter.toBytes(dependency.jobId()))
        .executeUpdate();
  }

  static SqlJobReadOperations reads(
      OracleStoreContext ctx, OracleJobRowMapper mapper, OracleTagOperations tags) {
    return new SqlJobReadOperations(
        ctx,
        SqlDialectCodec.ORACLE,
        OracleJobRowMapper.HYDRATION_SELECT,
        mapper::hydrateJobEntity,
        tags::hydrateTagsSingle,
        tags::hydrateTagsBatch);
  }

  @Override
  public SqlOperations operations(
      EntityManager em,
      RatchetOptions options,
      MetricsCollector metricsCollector,
      Consumer<List<JobEntity>> insertChildren) {
    OracleStoreContext ctx =
        new OracleStoreContext(
            em, metricsCollector, options.store().priorityBoostIntervalMinutes());
    OracleJobRowMapper mapper = new OracleJobRowMapper();
    OracleBusinessKeyReservations reservations = new OracleBusinessKeyReservations(ctx);
    var tags = new OracleTagOperations(ctx);
    SqlJobReadOperations reads = reads(ctx, mapper, tags);
    var jobs =
        new SqlJobCrudOperations(
            reads,
            new SqlJobCountOperations(new OracleCountScalars(ctx)),
            new OracleJobDeleteOperations(ctx, reservations),
            new OracleJobWriteOperations(ctx, reservations, tags),
            tags);
    var query = new OracleJobQueryOperations(ctx, mapper, tags);
    var batches = new OracleBatchOperations(ctx);
    var partitions = new SqlPartitionOperations(ctx, SqlDialectCodec.ORACLE, jobs, batches);
    var claims = new OracleJobClaimOperations(ctx, jobs);
    var lifecycle =
        new SqlJobLifecycleOperations(
            new OracleJobStatusTransitions(ctx),
            new OracleJobTerminalOperations(ctx, reservations, batches),
            OracleCancelJobsByTag.create(ctx, reservations),
            query);
    var nodeLocks = OracleNodeLockOperations.create(ctx);
    var archives = new OracleArchiveOperations(ctx, mapper, tags, jobs);
    var auxiliary = new OracleAuxiliaryOperations(ctx);
    var signals = OracleSignalOperations.create(ctx);
    var recurringJobs = new OracleRecurringJobOperations(ctx, reservations, tags, insertChildren);
    var extensions = new SqlExtensionOperations(new OracleExtensionOperations(ctx));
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
