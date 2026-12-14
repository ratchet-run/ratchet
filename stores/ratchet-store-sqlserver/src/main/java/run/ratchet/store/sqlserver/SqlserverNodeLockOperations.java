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

import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.LOCK_NAME;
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

final class SqlserverNodeLockOperations implements SqlNodeLockOperations.Dialect {
  // SQL Server allows at most 2,100 parameters, and chunks leave room below that limit.
  private static final int NODE_ID_CHUNK = 1000;

  private final SqlserverStoreContext ctx;

  private SqlserverNodeLockOperations(SqlserverStoreContext ctx) {
    this.ctx = ctx;
  }

  static SqlNodeLockOperations create(SqlserverStoreContext ctx) {
    return new SqlNodeLockOperations(
        ctx, SqlDialectCodec.SQLSERVER, new SqlserverNodeLockOperations(ctx));
  }

  @Override
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    requireLockName(name);
    requirePositiveDuration(ttl, "ttl");
    Objects.requireNonNull(nodeId, "nodeId");
    try {
      long ttlMicros = durationMicros(ttl);
      // expires_at is computed as whole seconds + sub-second microsecond remainder: DATEADD's
      // interval argument is a 32-bit int and a microsecond TTL overflows it past ~35.8 minutes.
      // The name and the driver's string parameters are both NVARCHAR, so the MERGE seeks the
      // primary key. A scan under HOLDLOCK would range-lock every lock row until commit.
      // language=SQL Server
      String sql =
          """
          MERGE scheduler_lock WITH (HOLDLOCK) AS tgt
          USING (VALUES (?, ?, ?))
            AS src(lock_name, owner_node, ttl_micros)
            ON tgt.lock_name = src.lock_name
          WHEN MATCHED AND DATALENGTH(tgt.lock_name) = DATALENGTH(src.lock_name)
            AND (tgt.expires_at < SYSUTCDATETIME() OR (
              tgt.owner_node = src.owner_node
              AND DATALENGTH(tgt.owner_node) = DATALENGTH(src.owner_node))) THEN UPDATE SET
            owner_node = src.owner_node,
            locked_at = SYSUTCDATETIME(),
            expires_at = DATEADD(MICROSECOND, src.ttl_micros % 1000000,
                                 DATEADD(SECOND, src.ttl_micros / 1000000, SYSUTCDATETIME()))
          WHEN NOT MATCHED THEN INSERT (lock_name, owner_node, locked_at, expires_at)
            VALUES (src.lock_name, src.owner_node, SYSUTCDATETIME(),
                    DATEADD(MICROSECOND, src.ttl_micros % 1000000,
                            DATEADD(SECOND, src.ttl_micros / 1000000, SYSUTCDATETIME())));
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, name)
              .setParameter(2, nodeId)
              .setParameter(3, ttlMicros)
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
      // DATEADD's interval argument is a 32-bit int; microseconds overflow it at ~35.8 minutes, so
      // add whole seconds and the sub-second microsecond remainder separately. Whole seconds fit an
      // int for any realistic lease.
      var lockName = SqlDialectCodec.SQLSERVER.exactTextKey(LOCK_NAME, name);
      var owner = SqlDialectCodec.SQLSERVER.exactTextKey(OWNER_NODE, nodeId);
      // language=SQL Server
      String sql =
          """
          UPDATE scheduler_lock
          SET expires_at = DATEADD(MICROSECOND, ? %% 1000000,
                                   DATEADD(SECOND, ? / 1000000, SYSUTCDATETIME()))
          WHERE %s AND %s
          """
              .formatted(lockName.sql(), owner.sql());
      var update =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, extensionMicros)
              .setParameter(2, extensionMicros);
      int ownerPosition = lockName.bind(update, 3);
      owner.bind(update, ownerPosition);
      return update.executeUpdate() > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("renew lock", e);
    }
  }

  @Override
  public void upsertHeartbeat(String nodeId, Instant ts) {
    Objects.requireNonNull(nodeId, "nodeId");
    Objects.requireNonNull(ts, "ts");
    try {
      // language=SQL Server
      String sql =
          """
          MERGE scheduler_node WITH (HOLDLOCK) AS tgt
          USING (VALUES (?, ?, ?))
            AS src(node_id, heartbeat_ts, started_at)
            ON tgt.node_id = src.node_id
          WHEN MATCHED AND DATALENGTH(tgt.node_id) = DATALENGTH(CAST(src.node_id AS NVARCHAR(MAX)))
            THEN UPDATE SET heartbeat_ts = src.heartbeat_ts
          WHEN NOT MATCHED THEN INSERT (node_id, heartbeat_ts, started_at)
            VALUES (src.node_id, src.heartbeat_ts, src.started_at);
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, nodeId)
              .setParameter(2, Timestamp.from(ts))
              .setParameter(3, Timestamp.from(ts))
              .executeUpdate();
      if (updated == 0) {
        throw new IllegalArgumentException("node id collides with a stored node id");
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("upsert heartbeat", e);
    }
  }

  @Override
  public String inactiveNodesSql(String operator) {
    return "SELECT * FROM scheduler_node WHERE heartbeat_ts "
        + operator
        + " ? ORDER BY (SELECT 1) OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY";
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
  public int nodeIdChunkSize() {
    return NODE_ID_CHUNK;
  }

  @Override
  public boolean lockInactiveNode(String nodeId, Instant cutoff) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      String sql =
          "SELECT node_id FROM scheduler_node"
              + " WITH (REPEATABLEREAD, ROWLOCK, FORCESEEK(pk_scheduler_node(node_id)))"
              + " WHERE node_id = ? AND heartbeat_ts "
              + bound.operator()
              + " ?";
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
    return "SELECT DATEDIFF_BIG(MILLISECOND, '19700101', SYSUTCDATETIME())";
  }
}
