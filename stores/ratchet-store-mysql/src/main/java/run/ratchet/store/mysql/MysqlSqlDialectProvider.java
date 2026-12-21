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
import jakarta.persistence.PersistenceException;
import java.util.List;
import java.util.function.Consumer;
import org.jboss.logging.Logger;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptions.IsolationCheckMode;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.IsolationCheck;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobReadOperations;
import run.ratchet.store.sql.SqlOperationAssembly;
import run.ratchet.store.sql.SqlStoreBootstrap;

/** Creates MySQL store operations and runs its database-specific startup checks. */
public final class MysqlSqlDialectProvider implements SqlStoreBootstrap {
  /** Returns a row for each name that the server knows. MariaDB 10.11 has only tx_isolation. */
  static final String ISOLATION_SQL =
      """
      SHOW SESSION VARIABLES
      WHERE Variable_name IN ('transaction_isolation', 'tx_isolation')
      """;

  private static final Logger log = Logger.getLogger(MysqlSqlDialectProvider.class);

  @Override
  public void checkIsolation(EntityManager em, RatchetOptions options) {
    IsolationCheckMode mode = options.store().isolationCheckMode();
    Object level = null;
    if (mode != IsolationCheckMode.DISABLE) {
      try {
        // Reading an unknown variable fails, and the failure rolls back a surrounding transaction.
        List<?> rows = NativeQueries.create(em, ISOLATION_SQL).getResultList();
        level = rows.isEmpty() ? null : ((Object[]) rows.get(0))[1];
      } catch (PersistenceException | IllegalStateException e) {
        log.debug("Could not check the MySQL isolation level", e);
      }
    }
    IsolationCheck.verifyValue(
        "MySQL session isolation",
        "MySQL isolation level",
        level,
        List.of("READ-COMMITTED", "REPEATABLE-READ"),
        "Use MySQL default REPEATABLE READ or READ COMMITTED for Ratchet transactions.",
        mode);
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
  public SqlOperationAssembly bind(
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
    return new SqlOperationAssembly(
        ctx,
        SqlDialectCodec.MYSQL,
        reads,
        new MysqlCountScalars(ctx),
        new MysqlJobDeleteOperations(ctx, reservations),
        new MysqlJobWriteOperations(ctx, reservations, tags),
        tags,
        jobs -> {
          var query = new MysqlJobQueryOperations(ctx, mapper, tags);
          var batches = new MysqlBatchOperations(ctx);
          return new SqlOperationAssembly.Strategies(
              query,
              batches,
              new MysqlJobClaimOperations(ctx, jobs),
              new MysqlJobStatusTransitions(ctx),
              new MysqlJobTerminalOperations(ctx, reservations, batches),
              MysqlCancelJobsByTag.create(ctx, reservations),
              MysqlNodeLockOperations.create(ctx),
              new MysqlArchiveOperations(ctx, mapper, tags, jobs),
              new MysqlAuxiliaryOperations(ctx),
              MysqlSignalOperations.create(ctx),
              new MysqlRecurringJobOperations(ctx, reservations, tags, insertChildren),
              new MysqlExtensionOperations(ctx));
        });
  }
}
