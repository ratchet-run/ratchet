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
package run.ratchet.store.postgresql;

import jakarta.persistence.EntityManager;
import java.util.List;
import java.util.function.Consumer;
import run.ratchet.api.RatchetOptions;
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

/**
 * Creates the Postgresql operations and supplies its database-specific startup and payload
 * statements.
 */
public final class PostgresqlSqlDialectProvider implements SqlDialectProvider {
  @Override
  public SqlDialectCodec codec() {
    return SqlDialectCodec.POSTGRESQL;
  }

  @Override
  public void checkIsolation(EntityManager em, RatchetOptions options) {
    IsolationCheck.verifyReadCommitted(
        em,
        "PostgreSQL",
        List.of("SHOW transaction_isolation"),
        "read committed",
        "SERIALIZABLE and REPEATABLE READ both surface SQLState 40001 serialization failures on"
            + " concurrent job claims, which Ratchet's claim loop does not retry. Set"
            + " default_transaction_isolation = 'read committed' in postgresql.conf or unset any"
            + " connection pool isolation override.",
        options.store().isolationCheckMode());
  }

  @Override
  public void validateStoredKeys(EntityManager em) {
    SqlStoredKeyCheck.validateOnce(em, SqlStoredKeyCheck.Dialect.POSTGRESQL);
  }

  @Override
  public void writeDependencyPayload(
      EntityManager em, JobCompletionPlan.DependencyTransition dependency) {
    NativeQueries.create(
            em,
            """
            UPDATE scheduler_job SET row_version = row_version + 1, payload = CAST(? AS jsonb), encryption_key_id = ? WHERE job_id = ?
            """)
        .setParameter(1, dependency.payload())
        .setParameter(2, dependency.encryptionKeyId())
        .setParameter(3, dependency.jobId())
        .executeUpdate();
  }

  static SqlJobReadOperations reads(PostgresqlStoreContext ctx, PostgresqlTagOperations tags) {
    return new SqlJobReadOperations(
        ctx,
        SqlDialectCodec.POSTGRESQL,
        PostgresqlJobRowMapper.hydrationSelect(),
        PostgresqlJobRowMapper::hydrate,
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
        new PostgresqlStoreContext(
            em, metricsCollector, options.store().priorityBoostIntervalMinutes());
    var reservations = new PostgresqlBusinessKeyReservations(ctx);
    var tags = new PostgresqlTagOperations(ctx);
    SqlJobReadOperations reads = reads(ctx, tags);
    PostgresqlJobDeleteOperations deletes = new PostgresqlJobDeleteOperations(ctx, reservations);
    var jobs =
        new SqlJobCrudOperations(
            reads,
            new SqlJobCountOperations(new PostgresqlCountScalars(ctx)),
            deletes,
            new PostgresqlJobWriteOperations(ctx, reservations, tags),
            tags);
    var query = new PostgresqlJobQueryOperations(ctx, tags);
    var batches = new PostgresqlBatchOperations(ctx);
    var partitions = new SqlPartitionOperations(ctx, SqlDialectCodec.POSTGRESQL, jobs, batches);
    var claims = new PostgresqlJobClaimOperations(ctx, reads);
    var lifecycle =
        new SqlJobLifecycleOperations(
            new PostgresqlJobStatusTransitions(ctx),
            new PostgresqlJobTerminalOperations(ctx, reservations, batches),
            new PostgresqlJobRecurringAndResetOperations(ctx),
            query);
    var nodeLocks = PostgresqlNodeLockOperations.create(ctx);
    var archives = new PostgresqlArchiveOperations(ctx, reads, deletes);
    var auxiliary = new PostgresqlAuxiliaryOperations(ctx);
    var signals = PostgresqlSignalOperations.create(ctx);
    var recurringJobs =
        new PostgresqlRecurringJobOperations(ctx, reservations, tags, insertChildren);
    var extensions = new SqlExtensionOperations(new PostgresqlExtensionOperations(ctx));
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
