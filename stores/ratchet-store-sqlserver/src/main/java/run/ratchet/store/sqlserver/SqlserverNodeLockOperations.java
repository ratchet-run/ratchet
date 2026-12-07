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

import static run.ratchet.store.util.LockValidation.durationMicros;
import static run.ratchet.store.util.LockValidation.requireLockName;
import static run.ratchet.store.util.LockValidation.requirePositiveDuration;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.ExclusiveMicrosecondCutoff;
import run.ratchet.store.sql.SqlOperations;

final class SqlserverNodeLockOperations implements SqlOperations.NodeLocks {

  private static final int MAX_INACTIVE_NODES = 1000;
  // SQL Server allows at most 2,100 parameters, and chunks leave room below that limit.
  private static final int NODE_ID_CHUNK = 1000;

  private final SqlserverStoreContext ctx;

  SqlserverNodeLockOperations(SqlserverStoreContext ctx) {
    this.ctx = ctx;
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
          WHEN MATCHED AND (tgt.expires_at < SYSUTCDATETIME()
                            OR tgt.owner_node = src.owner_node) THEN UPDATE SET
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
  public void unlock(String name, String nodeId) {
    requireLockName(name);
    Objects.requireNonNull(nodeId, "nodeId");
    try {
      // language=SQL Server
      String sql = "DELETE FROM scheduler_lock WHERE lock_name = ? AND owner_node = ?";
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, name)
          .setParameter(2, nodeId)
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("unlock", e);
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
      // language=SQL Server
      String sql =
          """
          UPDATE scheduler_lock
          SET expires_at = DATEADD(MICROSECOND, ? % 1000000,
                                   DATEADD(SECOND, ? / 1000000, SYSUTCDATETIME()))
          WHERE lock_name = ? AND owner_node = ?
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, extensionMicros)
              .setParameter(2, extensionMicros)
              .setParameter(3, name)
              .setParameter(4, nodeId)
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
      // language=SQL Server
      String sql =
          """
          MERGE scheduler_node WITH (HOLDLOCK) AS tgt
          USING (VALUES (?, ?, ?))
            AS src(node_id, heartbeat_ts, started_at)
            ON tgt.node_id = src.node_id
          WHEN MATCHED THEN UPDATE SET heartbeat_ts = src.heartbeat_ts
          WHEN NOT MATCHED THEN INSERT (node_id, heartbeat_ts, started_at)
            VALUES (src.node_id, src.heartbeat_ts, src.started_at);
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
  public Optional<NodeEntity> findNodeById(String nodeId) {
    try {
      return Optional.ofNullable(ctx.em().find(NodeEntity.class, nodeId));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find node by id", e);
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<NodeEntity> findInactiveNodesSince(Instant cutoff) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      // language=SQL Server
      String sql =
          "SELECT * FROM scheduler_node WHERE heartbeat_ts "
              + bound.operator()
              + " ?"
              + " ORDER BY (SELECT 1) OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY";
      return NativeQueries.create(ctx.em(), sql, NodeEntity.class)
          .setParameter(1, bound.timestamp())
          .setParameter(2, MAX_INACTIVE_NODES)
          .getResultList();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find inactive nodes", e);
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<NodeEntity> findAllNodes(int limit) {
    if (limit <= 0) {
      return List.of();
    }
    try {
      // language=SQL Server
      String sql =
          "SELECT * FROM scheduler_node ORDER BY heartbeat_ts DESC"
              + " OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY";
      return NativeQueries.create(ctx.em(), sql, NodeEntity.class)
          .setParameter(1, limit)
          .getResultList();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find all nodes", e);
    }
  }

  @Override
  public int deleteInactiveNodesSince(Instant cutoff) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      // language=SQL Server
      String sql = "DELETE FROM scheduler_node WHERE heartbeat_ts " + bound.operator() + " ?";
      return NativeQueries.create(ctx.em(), sql).setParameter(1, bound.timestamp()).executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete inactive nodes", e);
    }
  }

  @Override
  public boolean lockInactiveNode(String nodeId, Instant cutoff) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      String sql =
          "SELECT 1 FROM scheduler_node"
              + " WITH (REPEATABLEREAD, ROWLOCK, FORCESEEK(pk_scheduler_node(node_id)))"
              + " WHERE node_id = ? AND heartbeat_ts "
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
  public int deleteInactiveNodesByIds(Collection<String> nodeIds) {
    return deleteInactiveNodesByIds(nodeIds, null);
  }

  @Override
  public int deleteInactiveNodesByIds(Collection<String> nodeIds, Instant cutoff) {
    if (nodeIds.isEmpty()) {
      return 0;
    }
    try {
      var remaining = new LinkedHashSet<>(nodeIds);
      var ids = new ArrayList<>(remaining);
      // A plain read sees a hold that another transaction has locked, without waiting for it.
      for (int offset = 0; offset < ids.size(); offset += NODE_ID_CHUNK) {
        var chunk = ids.subList(offset, Math.min(offset + NODE_ID_CHUNK, ids.size()));
        String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
        // language=SQL Server
        String heldSql =
            """
            SELECT DISTINCT held_by_node FROM scheduler_business_key_reservation
            WHERE held_until IS NOT NULL AND held_by_node IN (
            """
                + placeholders
                + ")";
        var heldQuery = NativeQueries.create(ctx.em(), heldSql);
        int parameter = 1;
        for (String nodeId : chunk) {
          heldQuery.setParameter(parameter++, nodeId);
        }
        for (Object heldByNode : heldQuery.getResultList()) {
          remaining.remove(String.valueOf(heldByNode));
        }
      }
      if (remaining.isEmpty()) {
        return 0;
      }
      ids = new ArrayList<>(remaining);
      int deleted = 0;
      for (int offset = 0; offset < ids.size(); offset += NODE_ID_CHUNK) {
        var chunk = ids.subList(offset, Math.min(offset + NODE_ID_CHUNK, ids.size()));
        String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
        // language=SQL Server
        var bound = new ExclusiveMicrosecondCutoff(cutoff);
        String sql =
            "DELETE FROM scheduler_node WHERE node_id IN ("
                + placeholders
                + ")"
                + (cutoff == null ? "" : " AND heartbeat_ts " + bound.operator() + " ?");
        var query = NativeQueries.create(ctx.em(), sql);
        int parameter = 1;
        for (String nodeId : chunk) {
          query.setParameter(parameter++, nodeId);
        }
        if (cutoff != null) query.setParameter(parameter, bound.timestamp());
        deleted += query.executeUpdate();
      }
      return deleted;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete inactive nodes by id", e);
    }
  }

  @Override
  public Instant getDatabaseTime() {
    try {
      // language=SQL Server
      String sql = "SELECT DATEDIFF_BIG(MILLISECOND, '19700101', SYSUTCDATETIME())";
      Object epochMillis = NativeQueries.create(ctx.em(), sql).getSingleResult();
      if (epochMillis instanceof Number n) {
        return Instant.ofEpochMilli(n.longValue());
      }
      throw new IllegalStateException(
          "Unexpected database epoch millis result type: "
              + (epochMillis == null ? "null" : epochMillis.getClass().getName()));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("get database time", e);
    }
  }
}
