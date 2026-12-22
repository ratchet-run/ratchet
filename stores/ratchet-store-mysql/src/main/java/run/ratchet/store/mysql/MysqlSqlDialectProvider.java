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
  // Two startup queries leak a JTA transaction on OpenLiberty.
  private static final String SESSION_VARIABLES_SQL =
      """
      SHOW SESSION VARIABLES
      WHERE Variable_name IN ('transaction_isolation', 'tx_isolation', 'innodb_snapshot_isolation')
      """;

  private static final Logger log = Logger.getLogger(MysqlSqlDialectProvider.class);

  // SqlJobStoreImpl calls checkIsolation then bind on the same fresh provider instance.
  private boolean variablePresent;
  private Object snapshotValue;

  @Override
  public void checkIsolation(EntityManager em, RatchetOptions options) {
    IsolationCheckMode mode = options.store().isolationCheckMode();
    Object level = null;
    // A store bound earlier to this entity manager must not hint the probe; bind decides again.
    NativeQueries.prefixStatements(em, "");
    if (mode != IsolationCheckMode.DISABLE || options.store().mariadbSnapshotIsolationHint()) {
      try {
        // Reading an unknown variable fails, and the failure rolls back a surrounding transaction.
        List<?> rows = NativeQueries.create(em, SESSION_VARIABLES_SQL).getResultList();
        Object transactionIsolation = null;
        Object txIsolation = null;
        for (Object row : rows) {
          Object[] columns = (Object[]) row;
          String name = (String) columns[0];
          if ("transaction_isolation".equalsIgnoreCase(name)) {
            transactionIsolation = columns[1];
          } else if ("tx_isolation".equalsIgnoreCase(name)) {
            txIsolation = columns[1];
          } else if (MysqlSnapshotIsolation.VARIABLE.equalsIgnoreCase(name)) {
            variablePresent = true;
            snapshotValue = columns[1];
          }
        }
        level = transactionIsolation != null ? transactionIsolation : txIsolation;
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
    boolean hint = options.store().mariadbSnapshotIsolationHint() && variablePresent;
    NativeQueries.prefixStatements(em, hint ? MysqlSnapshotIsolation.HINT : "");
    if (variablePresent) {
      log.infof(
          hint
              ? """
              MariaDB innodb_snapshot_isolation is %s. Ratchet runs its own statements with \
              this check off. Your own statements keep the server setting. Set \
              ratchet.mariadb.snapshot-isolation-hint=false to turn this off.\
              """
              : """
              MariaDB innodb_snapshot_isolation is %s and ratchet.mariadb.snapshot-isolation-hint \
              is false. Ratchet's statements keep the server setting, and Ratchet reports error \
              1020 as a transient store failure.\
              """,
          snapshotValue);
    }
    MysqlStoreContext ctx =
        new MysqlStoreContext(
            em, metricsCollector, options.store().priorityBoostIntervalMinutes(), hint);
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
