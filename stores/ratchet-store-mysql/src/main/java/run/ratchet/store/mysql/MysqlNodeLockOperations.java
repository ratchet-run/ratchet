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

import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.LOCK_NAME;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.NODE_ID;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.OWNER_NODE;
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

final class MysqlNodeLockOperations implements SqlNodeLockOperations.Dialect {
  private final MysqlStoreContext ctx;

  private MysqlNodeLockOperations(MysqlStoreContext ctx) {
    this.ctx = ctx;
  }

  static SqlNodeLockOperations create(MysqlStoreContext ctx) {
    return new SqlNodeLockOperations(ctx, SqlDialectCodec.MYSQL, new MysqlNodeLockOperations(ctx));
  }

  @Override
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    /*
     * SqlJobStoreImpl runs both statements in one REQUIRES_NEW transaction. The no-op
     * upsert takes an exclusive record lock even when another node owns the lease. Only
     * the conditional UPDATE decides ownership; upsert counts depend on CLIENT_FOUND_ROWS.
     */
    try {
      requireLockName(name);
      requirePositiveDuration(ttl, "ttl");
      Objects.requireNonNull(nodeId, "nodeId");
      long ttlMicros = durationMicros(ttl);
      // Duplicate-key INSERT IGNORE takes shared locks that can deadlock when the holder
      // deletes its lease. Acquire the row exclusively before checking whether it is available.
      String ensureRowSql =
          """
          INSERT INTO scheduler_lock (lock_name, owner_node, locked_at, expires_at)
          VALUES (?, ?, NOW(6), DATE_ADD(NOW(6), INTERVAL ? MICROSECOND))
          ON DUPLICATE KEY UPDATE lock_name = lock_name
          """;
      NativeQueries.create(ctx.em(), ensureRowSql)
          .setParameter(1, name)
          .setParameter(2, nodeId)
          .setParameter(3, ttlMicros)
          .executeUpdate();

      var lockName = SqlDialectCodec.MYSQL.exactTextKey(LOCK_NAME, name);
      var owner = SqlDialectCodec.MYSQL.exactTextKey(OWNER_NODE, nodeId);
      // language=MySQL
      String updateSql =
          """
          UPDATE scheduler_lock
          SET owner_node = ?,
              locked_at = CASE
                WHEN locked_at = NOW(6) THEN locked_at + INTERVAL 1 MICROSECOND
                ELSE NOW(6)
              END,
              expires_at = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND)
          WHERE %s
            AND (expires_at < NOW(6) OR (%s))
          """
              .formatted(lockName.sql(), owner.sql());
      var update =
          NativeQueries.create(ctx.em(), updateSql)
              .setParameter(1, nodeId)
              .setParameter(2, ttlMicros);
      int ownerPosition = lockName.bind(update, 3);
      owner.bind(update, ownerPosition);
      return update.executeUpdate() > 0;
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
      var lockName = SqlDialectCodec.MYSQL.exactTextKey(LOCK_NAME, name);
      var owner = SqlDialectCodec.MYSQL.exactTextKey(OWNER_NODE, nodeId);
      // language=MySQL
      String sql =
          """
          UPDATE scheduler_lock SET expires_at = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND)
          WHERE %s AND %s
          """
              .formatted(lockName.sql(), owner.sql());
      var update = NativeQueries.create(ctx.em(), sql).setParameter(1, durationMicros(extension));
      int ownerPosition = lockName.bind(update, 2);
      owner.bind(update, ownerPosition);
      return update.executeUpdate() > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("renew lock", e);
    }
  }

  @Override
  public void upsertHeartbeat(String nodeId, Instant ts) {
    try {
      Timestamp tsTs = Timestamp.from(ts);
      // language=MySQL
      String sql =
          """
          INSERT INTO scheduler_node (node_id, heartbeat_ts, started_at)
          VALUES (?, ?, ?)
          ON DUPLICATE KEY UPDATE heartbeat_ts =
            IF(OCTET_LENGTH(node_id) = OCTET_LENGTH(VALUES(node_id)), VALUES(heartbeat_ts), heartbeat_ts)
          """;
      int affected =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, nodeId)
              .setParameter(2, tsTs)
              .setParameter(3, tsTs)
              .executeUpdate();
      // Only a duplicate-key update that changed the heartbeat reports two affected rows.
      if (affected == 2) {
        return;
      }
      // Inserts and unchanged rows can report the same count, and connectors can normalize it.
      // Confirm the exact key while the upsert still holds the primary key lock.
      var node = SqlDialectCodec.MYSQL.exactTextKey(NODE_ID, nodeId);
      String exactNode =
          "SELECT node_id FROM scheduler_node WHERE " + node.sql() + " LOCK IN SHARE MODE";
      var query = NativeQueries.create(ctx.em(), exactNode);
      node.bind(query, 1);
      if (query.getResultList().isEmpty()) {
        throw new IllegalArgumentException("node id collides with a stored node id");
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("upsert heartbeat", e);
    }
  }

  @Override
  public boolean lockInactiveNode(String nodeId, Instant cutoff) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      String sql =
          "SELECT node_id FROM scheduler_node FORCE INDEX (PRIMARY) WHERE node_id = ?"
              + " AND heartbeat_ts "
              + bound.operator()
              + " ? LOCK IN SHARE MODE";
      return NativeQueries.create(ctx.em(), sql)
          .setParameter(1, nodeId)
          .setParameter(2, bound.timestamp())
          .getResultList()
          .contains(nodeId);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("lock inactive node", e);
    }
  }

  @Override
  public String databaseTimeSql() {
    return "SELECT CAST(ROUND(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000) AS SIGNED)";
  }
}
