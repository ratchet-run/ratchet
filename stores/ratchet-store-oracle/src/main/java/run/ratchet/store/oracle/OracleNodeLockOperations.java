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

import static run.ratchet.store.util.LockValidation.durationMicros;
import static run.ratchet.store.util.LockValidation.requireLockName;
import static run.ratchet.store.util.LockValidation.requirePositiveDuration;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.ExclusiveMicrosecondCutoff;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlNodeLockOperations;

final class OracleNodeLockOperations implements SqlNodeLockOperations.Dialect {
  private final OracleStoreContext ctx;

  private OracleNodeLockOperations(OracleStoreContext ctx) {
    this.ctx = ctx;
  }

  static SqlNodeLockOperations create(OracleStoreContext ctx) {
    return new SqlNodeLockOperations(
        ctx, SqlDialectCodec.ORACLE, new OracleNodeLockOperations(ctx));
  }

  @Override
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    /*
     * SqlJobStoreImpl runs the UPDATE and fallback INSERT in the same REQUIRES_NEW transaction.
     * The INSERT row count still decides the race.
     */
    try {
      requireLockName(name);
      requirePositiveDuration(ttl, "ttl");
      Objects.requireNonNull(nodeId, "nodeId");
      long ttlMicros = durationMicros(ttl);
      // language=Oracle
      String updateSql =
          """
          UPDATE scheduler_lock
          SET owner_node = ?,
              locked_at = CASE
                WHEN locked_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP) THEN locked_at + INTERVAL '0.000001' SECOND
                ELSE CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
              END,
              expires_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP) + NUMTODSINTERVAL(? / 1000000, 'SECOND')
          WHERE lock_name = ?
            AND (expires_at < CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP) OR owner_node = ?)
          """;
      int updated =
          NativeQueries.create(ctx.em(), updateSql)
              .setParameter(1, nodeId)
              .setParameter(2, ttlMicros)
              .setParameter(3, name)
              .setParameter(4, nodeId)
              .executeUpdate();
      if (updated > 0) {
        return true;
      }

      // IGNORE_ROW_ON_DUPKEY_INDEX gives INSERT IGNORE semantics: a row that would violate the
      // lock_name primary key is silently skipped and executeUpdate returns 0, so the loser of a
      // concurrent create-lock race observes inserted == 0 without an exception — the row count
      // still decides the race.
      // language=Oracle
      String insertSql =
          """
          INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_lock(lock_name)) */
          INTO scheduler_lock (lock_name, owner_node, locked_at, expires_at)
          VALUES (?, ?, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP) + NUMTODSINTERVAL(? / 1000000, 'SECOND'))
          """;
      int inserted =
          NativeQueries.create(ctx.em(), insertSql)
              .setParameter(1, name)
              .setParameter(2, nodeId)
              .setParameter(3, ttlMicros)
              .executeUpdate();
      return inserted > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("try lock", e);
    }
  }

  @Override
  public boolean renewLock(String name, Duration extension, String nodeId) {
    try {
      requireLockName(name);
      requirePositiveDuration(extension, "extension");
      Objects.requireNonNull(nodeId, "nodeId");
      // language=Oracle
      String sql =
          """
          UPDATE scheduler_lock SET expires_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP) + NUMTODSINTERVAL(? / 1000000, 'SECOND')
          WHERE lock_name = ? AND owner_node = ?
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, durationMicros(extension))
              .setParameter(2, name)
              .setParameter(3, nodeId)
              .executeUpdate();
      return updated > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("renew lock", e);
    }
  }

  @Override
  public void upsertHeartbeat(String nodeId, Instant ts) {
    try {
      Timestamp tsTs = Timestamp.from(ts);
      // language=Oracle
      String sql =
          """
          MERGE INTO scheduler_node d
          USING (SELECT ? AS node_id, ? AS heartbeat_ts, ? AS started_at FROM dual) s
          ON (d.node_id = s.node_id)
          WHEN MATCHED THEN UPDATE SET d.heartbeat_ts = s.heartbeat_ts
          WHEN NOT MATCHED THEN INSERT (node_id, heartbeat_ts, started_at)
            VALUES (s.node_id, s.heartbeat_ts, s.started_at)
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, nodeId)
          .setParameter(2, tsTs)
          .setParameter(3, tsTs)
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("upsert heartbeat", e);
    }
  }

  @Override
  public String inactiveNodesSql(String operator) {
    return "SELECT * FROM scheduler_node WHERE heartbeat_ts "
        + operator
        + " ? FETCH FIRST ? ROWS ONLY";
  }

  @Override
  public String allNodesSql() {
    return SqlNodeLockOperations.OFFSET_NODES_SQL;
  }

  @Override
  public Timestamp inactivityTimestamp(ExclusiveMicrosecondCutoff cutoff) {
    return cutoff.timestamp();
  }

  @Override
  public boolean lockInactiveNode(String nodeId, Instant cutoff) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      // First lock the key; evaluate the heartbeat in a fresh read after any lock wait.
      if (NativeQueries.create(
              ctx.em(), "SELECT 1 FROM scheduler_node WHERE node_id = ? FOR UPDATE")
          .setParameter(1, nodeId)
          .getResultList()
          .isEmpty()) {
        return false;
      }
      String sql =
          "SELECT 1 FROM scheduler_node WHERE node_id = ?"
              + " AND heartbeat_ts "
              + bound.operator()
              + " ?";
      return !NativeQueries.create(ctx.em(), sql)
          .setParameter(1, nodeId)
          .setParameter(2, bound.timestamp())
          .getResultList()
          .isEmpty();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("lock inactive node", e);
    }
  }

  @Override
  public String databaseTimeSql() {
    // EXTRACT over the UTC interval since the epoch keeps this session-time-zone independent.
    return """
    SELECT ROUND(
             (EXTRACT(DAY FROM d) * 86400
              + EXTRACT(HOUR FROM d) * 3600
              + EXTRACT(MINUTE FROM d) * 60
              + EXTRACT(SECOND FROM d)) * 1000)
    FROM (SELECT CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
                 - TIMESTAMP '1970-01-01 00:00:00' AS d FROM dual)
    """;
  }
}
