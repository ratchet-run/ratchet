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
package run.ratchet.store.mysql;

import jakarta.persistence.EntityManager;
import java.util.List;
import java.util.function.Consumer;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.migration.SqlStoredKeyCheck;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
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
 * Creates the Mysql operations and supplies its database-specific startup and payload statements.
 */
public final class MysqlSqlDialectProvider implements SqlDialectProvider {
  @Override
  public SqlDialectCodec codec() {
    return SqlDialectCodec.MYSQL;
  }

  @Override
  public void checkIsolation(EntityManager em, RatchetOptions options) {
    IsolationCheck.verifySupported(
        em,
        "MySQL",
        List.of("SELECT @@SESSION.transaction_isolation", "SELECT @@SESSION.tx_isolation"),
        List.of("READ-COMMITTED", "REPEATABLE-READ"),
        "Use MySQL default REPEATABLE READ or READ COMMITTED for Ratchet transactions.",
        options.store().isolationCheckMode());
  }

  @Override
  public void validateStoredKeys(EntityManager em) {
    SqlStoredKeyCheck.validateOnce(em, SqlStoredKeyCheck.Dialect.MYSQL);
  }

  @Override
  public void writeDependencyPayload(
      EntityManager em, JobCompletionPlan.DependencyTransition dependency) {
    NativeQueries.create(
            em,
            """
            UPDATE scheduler_job SET row_version = row_version + 1, payload = CAST(? AS JSON), encryption_key_id = ? WHERE job_id = ?
            """)
        .setParameter(1, dependency.payload())
        .setParameter(2, dependency.encryptionKeyId())
        .setParameter(3, UuidByteArrayConverter.toBytes(dependency.jobId()))
        .executeUpdate();
  }

  static SqlJobReadOperations reads(
      MysqlStoreContext ctx, MysqlJobRowMapper mapper, MysqlTagOperations tags) {
    return new SqlJobReadOperations(
        ctx,
        SqlDialectCodec.MYSQL,
        MysqlJobRowMapper.HYDRATION_SELECT,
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
    MysqlStoreContext ctx =
        new MysqlStoreContext(em, metricsCollector, options.store().priorityBoostIntervalMinutes());
    MysqlJobRowMapper mapper = new MysqlJobRowMapper();
    MysqlBusinessKeyReservations reservations = new MysqlBusinessKeyReservations(ctx);
    var tags = new MysqlTagOperations(ctx);
    SqlJobReadOperations reads = reads(ctx, mapper, tags);
    var jobs =
        new SqlJobCrudOperations(
            reads,
            new SqlJobCountOperations(new MysqlCountScalars(ctx)),
            new MysqlJobDeleteOperations(ctx, reservations),
            new MysqlJobWriteOperations(ctx, reservations, tags),
            tags);
    var query = new MysqlJobQueryOperations(ctx, mapper, tags);
    var batches = new MysqlBatchOperations(ctx);
    var partitions = new SqlPartitionOperations(ctx, SqlDialectCodec.MYSQL, jobs, batches);
    var claims = new MysqlJobClaimOperations(ctx, jobs);
    var lifecycle =
        new SqlJobLifecycleOperations(
            new MysqlJobStatusTransitions(ctx),
            new MysqlJobTerminalOperations(ctx, reservations, batches),
            new MysqlJobRecurringAndResetOperations(ctx, reservations),
            query);
    var nodeLocks = MysqlNodeLockOperations.create(ctx);
    var archives = new MysqlArchiveOperations(ctx, mapper, tags, jobs);
    var auxiliary = new MysqlAuxiliaryOperations(ctx);
    var signals = MysqlSignalOperations.create(ctx);
    var recurringJobs = new MysqlRecurringJobOperations(ctx, reservations, tags, insertChildren);
    var extensions = new SqlExtensionOperations(new MysqlExtensionOperations(ctx));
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
