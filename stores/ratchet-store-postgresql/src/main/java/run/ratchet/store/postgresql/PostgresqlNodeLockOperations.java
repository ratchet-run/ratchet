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

final class PostgresqlNodeLockOperations implements SqlNodeLockOperations.Dialect {
  private final PostgresqlStoreContext ctx;

  private PostgresqlNodeLockOperations(PostgresqlStoreContext ctx) {
    this.ctx = ctx;
  }

  static SqlNodeLockOperations create(PostgresqlStoreContext ctx) {
    return new SqlNodeLockOperations(
        ctx, SqlDialectCodec.POSTGRESQL, new PostgresqlNodeLockOperations(ctx));
  }

  @Override
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    requireLockName(name);
    requirePositiveDuration(ttl, "ttl");
    Objects.requireNonNull(nodeId, "nodeId");
    try {
      long ttlMicros = durationMicros(ttl);
      // language=PostgreSQL
      String sql =
          """
          INSERT INTO scheduler_lock (lock_name, owner_node, locked_at, expires_at)
          VALUES (?, ?, statement_timestamp(),
                  statement_timestamp() + ? * interval '1 microsecond')
          ON CONFLICT (lock_name) DO UPDATE SET
            owner_node = EXCLUDED.owner_node,
            locked_at = statement_timestamp(),
            expires_at = statement_timestamp() + ? * interval '1 microsecond'
          WHERE scheduler_lock.expires_at < statement_timestamp()
             OR scheduler_lock.owner_node = ?
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, name)
              .setParameter(2, nodeId)
              .setParameter(3, ttlMicros)
              .setParameter(4, ttlMicros)
              .setParameter(5, nodeId)
              .executeUpdate();
      return updated > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("try lock", e);
    }
  }

  @Override
  public boolean renewLock(String name, Duration extension, String nodeId) {
    requireLockName(name);
    requirePositiveDuration(extension, "extension");
    Objects.requireNonNull(nodeId, "nodeId");
    try {
      long extensionMicros = durationMicros(extension);
      // language=PostgreSQL
      String sql =
          """
          UPDATE scheduler_lock
          SET expires_at = statement_timestamp() + ? * interval '1 microsecond'
          WHERE lock_name = ? AND owner_node = ?
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, extensionMicros)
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
    Objects.requireNonNull(nodeId, "nodeId");
    Objects.requireNonNull(ts, "ts");
    try {
      // language=PostgreSQL
      String sql =
          """
          INSERT INTO scheduler_node (node_id, heartbeat_ts, started_at)
          VALUES (?, ?, ?)
          ON CONFLICT (node_id) DO UPDATE SET heartbeat_ts = EXCLUDED.heartbeat_ts
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, nodeId)
          .setParameter(2, Timestamp.from(ts))
          .setParameter(3, Timestamp.from(ts))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("upsert heartbeat", e);
    }
  }

  @Override
  public boolean lockInactiveNode(String nodeId, Instant cutoff) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      String sql =
          "SELECT 1 FROM scheduler_node WHERE node_id = ?"
              + " AND heartbeat_ts "
              + bound.operator()
              + " ? FOR SHARE";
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
    return "SELECT (EXTRACT(EPOCH FROM statement_timestamp()) * 1000)::bigint";
  }
}
