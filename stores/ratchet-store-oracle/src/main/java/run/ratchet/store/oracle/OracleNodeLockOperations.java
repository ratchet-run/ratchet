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

final class OracleNodeLockOperations implements SqlOperations.NodeLocks {

  private static final int MAX_INACTIVE_NODES = 1000;

  private final OracleStoreContext ctx;

  OracleNodeLockOperations(OracleStoreContext ctx) {
    this.ctx = ctx;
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
  public void unlock(String name, String nodeId) {
    try {
      requireLockName(name);
      Objects.requireNonNull(nodeId, "nodeId");
      // language=Oracle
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
      // language=Oracle
      String sql =
          "SELECT * FROM scheduler_node WHERE heartbeat_ts "
              + bound.operator()
              + " ? FETCH FIRST ? ROWS ONLY";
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
      // language=Oracle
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
      // language=Oracle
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
      String placeholders = String.join(",", Collections.nCopies(remaining.size(), "?"));
      // A plain read sees a hold that another transaction has locked, without waiting for it.
      // language=Oracle
      String heldSql =
          """
          SELECT DISTINCT held_by_node FROM scheduler_business_key_reservation
          WHERE held_until IS NOT NULL AND held_by_node IN (
          """
              + placeholders
              + ")";
      var heldQuery = NativeQueries.create(ctx.em(), heldSql);
      int parameter = 1;
      for (String nodeId : remaining) {
        heldQuery.setParameter(parameter++, nodeId);
      }
      for (Object heldByNode : heldQuery.getResultList()) {
        remaining.remove(String.valueOf(heldByNode));
      }
      if (remaining.isEmpty()) {
        return 0;
      }
      placeholders = String.join(",", Collections.nCopies(remaining.size(), "?"));
      // language=Oracle
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      String sql =
          "DELETE FROM scheduler_node WHERE node_id IN ("
              + placeholders
              + ")"
              + (cutoff == null ? "" : " AND heartbeat_ts " + bound.operator() + " ?");
      var query = NativeQueries.create(ctx.em(), sql);
      parameter = 1;
      for (String nodeId : remaining) {
        query.setParameter(parameter++, nodeId);
      }
      if (cutoff != null) query.setParameter(parameter, bound.timestamp());
      return query.executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete inactive nodes by id", e);
    }
  }

  @Override
  public Instant getDatabaseTime() {
    try {
      // Epoch millis from the UTC wall clock. EXTRACT over the interval since the epoch keeps the
      // computation session-time-zone independent (no UNIX_TIMESTAMP equivalent on Oracle).
      // language=Oracle
      String sql =
          """
          SELECT ROUND(
                   (EXTRACT(DAY FROM d) * 86400
                    + EXTRACT(HOUR FROM d) * 3600
                    + EXTRACT(MINUTE FROM d) * 60
                    + EXTRACT(SECOND FROM d)) * 1000)
          FROM (SELECT CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
                       - TIMESTAMP '1970-01-01 00:00:00' AS d FROM dual)
          """;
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
