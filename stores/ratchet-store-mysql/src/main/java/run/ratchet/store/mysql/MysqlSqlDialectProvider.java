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
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.sql.IsolationCheck;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlDialectProvider;
import run.ratchet.store.sql.SqlJobReadOperations;
import run.ratchet.store.sql.SqlOperationAssembly;
import run.ratchet.store.sql.SqlOperations;

/** Creates MySQL store operations and runs its database-specific startup checks. */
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

  static SqlJobReadOperations reads(
      MysqlStoreContext ctx, MysqlJobRowMapper mapper, MysqlTagOperations tags) {
    return new SqlJobReadOperations(
        ctx,
        SqlDialectCodec.MYSQL,
        MysqlJobRowMapper.HYDRATION_SELECT,
        mapper::hydrateJobEntity,
        tags);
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
    var assembly =
        new SqlOperationAssembly(
            ctx,
            codec(),
            reads,
            new MysqlCountScalars(ctx),
            new MysqlJobDeleteOperations(ctx, reservations),
            new MysqlJobWriteOperations(ctx, reservations, tags),
            tags);
    var query = new MysqlJobQueryOperations(ctx, mapper, tags);
    var batches = new MysqlBatchOperations(ctx);
    return assembly.assemble(
        query,
        batches,
        new MysqlJobClaimOperations(ctx, assembly.jobs()),
        new MysqlJobStatusTransitions(ctx),
        new MysqlJobTerminalOperations(ctx, reservations, batches),
        MysqlCancelJobsByTag.create(ctx, reservations),
        MysqlNodeLockOperations.create(ctx),
        new MysqlArchiveOperations(ctx, mapper, tags, assembly.jobs()),
        new MysqlAuxiliaryOperations(ctx),
        MysqlSignalOperations.create(ctx),
        new MysqlRecurringJobOperations(ctx, reservations, tags, insertChildren),
        new MysqlExtensionOperations(ctx));
  }
}
