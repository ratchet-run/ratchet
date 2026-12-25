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
package run.ratchet.store.sql;

import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.HELD_BY_NODE;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.LOCK_NAME;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.NODE_ID;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.OWNER_NODE;
import static run.ratchet.store.util.LockValidation.requireLockName;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import run.ratchet.api.Nullable;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlDialectCodec.ExactText;

/** Common SQL node and lease operations used by the existing store transaction boundary. */
public final class SqlNodeLockOperations implements SqlOperations.NodeLocks {
  private static final int MAX_INACTIVE_NODES = 1000;

  // Oracle and SQL Server use the same ordered pagination statement.
  public static final String OFFSET_NODES_SQL =
      "SELECT * FROM scheduler_node ORDER BY heartbeat_ts DESC OFFSET 0 ROWS FETCH NEXT ? ROWS"
          + " ONLY";

  public interface Dialect {
    boolean tryLock(String name, Duration ttl, String nodeId);

    boolean renewLock(String name, Duration extension, String nodeId);

    void upsertHeartbeat(String nodeId, Instant timestamp);

    boolean lockInactiveNode(String nodeId, Instant cutoff);

    default String inactiveNodesSql(String operator) {
      return "SELECT * FROM scheduler_node WHERE heartbeat_ts " + operator + " ? LIMIT ?";
    }

    default String allNodesSql() {
      return "SELECT * FROM scheduler_node ORDER BY heartbeat_ts DESC LIMIT ?";
    }

    default Timestamp inactivityTimestamp(ExclusiveMicrosecondCutoff cutoff) {
      return Timestamp.from(cutoff.floor());
    }

    String databaseTimeSql();

    default int nodeIdChunkSize() {
      return Integer.MAX_VALUE;
    }
  }

  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final Dialect dialect;

  public SqlNodeLockOperations(
      AbstractSqlStoreContext ctx, SqlDialectCodec codec, Dialect dialect) {
    this.ctx = ctx;
    this.codec = codec;
    this.dialect = dialect;
  }

  @Override
  public boolean tryLock(String name, Duration ttl, String nodeId) {
    return dialect.tryLock(name, ttl, nodeId);
  }

  @Override
  public void unlock(String name, String nodeId) {
    deleteLease(name, nodeId);
  }

  @Override
  public Optional<Boolean> releaseLeaseFromInactiveNode(
      String name, String storedOwner, Instant cutoff) {
    return Optional.of(lockInactiveNode(storedOwner, cutoff) && deleteLease(name, storedOwner));
  }

  private boolean deleteLease(String name, String nodeId) {
    try {
      requireLockName(name);
      Objects.requireNonNull(nodeId, "nodeId");
      var lockName = codec.exactTextKey(LOCK_NAME, name);
      var owner = codec.exactTextKey(OWNER_NODE, nodeId);
      String sql = "DELETE FROM scheduler_lock WHERE " + lockName.sql() + " AND " + owner.sql();
      Query query = NativeQueries.create(ctx.em(), sql);
      int ownerPosition = lockName.bind(query, 1);
      owner.bind(query, ownerPosition);
      return query.executeUpdate() != 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("unlock", e);
    }
  }

  @Override
  public boolean renewLock(String name, Duration extension, String nodeId) {
    return dialect.renewLock(name, extension, nodeId);
  }

  @Override
  public void upsertHeartbeat(String nodeId, Instant ts) {
    dialect.upsertHeartbeat(nodeId, ts);
  }

  @Override
  public Optional<NodeEntity> findNodeById(String nodeId) {
    try {
      var node = codec.exactTextKey(NODE_ID, nodeId);
      var query =
          NativeQueries.create(
              ctx.em(), "SELECT * FROM scheduler_node WHERE " + node.sql(), NodeEntity.class);
      node.bind(query, 1);
      List<?> nodes = query.getResultList();
      return nodes.isEmpty() ? Optional.empty() : Optional.of((NodeEntity) nodes.get(0));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find node by id", e);
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<NodeEntity> findInactiveNodesSince(Instant cutoff) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(cutoff);
      return NativeQueries.create(
              ctx.em(), dialect.inactiveNodesSql(bound.operator()), NodeEntity.class)
          .setParameter(1, dialect.inactivityTimestamp(bound))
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
      return NativeQueries.create(ctx.em(), dialect.allNodesSql(), NodeEntity.class)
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
      String sql = "DELETE FROM scheduler_node WHERE heartbeat_ts " + bound.operator() + " ?";
      return NativeQueries.create(ctx.em(), sql)
          .setParameter(1, dialect.inactivityTimestamp(bound))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete inactive nodes", e);
    }
  }

  @Override
  public boolean lockInactiveNode(String nodeId, Instant cutoff) {
    return dialect.lockInactiveNode(nodeId, cutoff);
  }

  @Override
  public int deleteInactiveNodesByIds(Collection<String> nodeIds) {
    return deleteInactiveNodesByIds(nodeIds, null);
  }

  @Override
  public int deleteInactiveNodesByIds(Collection<String> nodeIds, @Nullable Instant cutoff) {
    if (nodeIds.isEmpty()) {
      return 0;
    }
    try {
      var remaining = new LinkedHashSet<>(nodeIds);
      var ids = new ArrayList<>(remaining);
      int chunkSize = dialect.nodeIdChunkSize();
      // A plain read sees a hold that another transaction has locked, without waiting for it.
      for (int offset = 0; offset < ids.size(); ) {
        int end = offset + Math.min(chunkSize, ids.size() - offset);
        String heldSql =
            "SELECT held_by_node FROM scheduler_business_key_reservation"
                + " WHERE owner_table = 'QUEUE' AND held_until IS NOT NULL AND ";
        var heldQuery =
            nodeIdsQuery(
                heldSql,
                codec.exactTextKeys(HELD_BY_NODE, ids.subList(offset, end)),
                null,
                " GROUP BY " + codec.exactTextGrouping("held_by_node"));
        for (Object heldByNode : heldQuery.getResultList()) {
          remaining.remove(String.valueOf(heldByNode));
        }
        offset = end;
      }
      ids = new ArrayList<>(remaining);
      var bound = cutoff == null ? null : new ExclusiveMicrosecondCutoff(cutoff);
      int deleted = 0;
      for (int offset = 0; offset < ids.size(); ) {
        int end = offset + Math.min(chunkSize, ids.size() - offset);
        var query =
            nodeIdsQuery(
                "DELETE FROM scheduler_node WHERE ",
                codec.exactTextKeys(NODE_ID, ids.subList(offset, end)),
                bound,
                "");
        deleted += query.executeUpdate();
        offset = end;
      }
      return deleted;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete inactive nodes by id", e);
    }
  }

  private Query nodeIdsQuery(
      String sqlPrefix,
      ExactText match,
      @Nullable ExclusiveMicrosecondCutoff cutoff,
      String suffix) {
    String sql =
        sqlPrefix
            + match.sql()
            + (cutoff == null ? "" : " AND heartbeat_ts " + cutoff.operator() + " ?")
            + suffix;
    Query query = NativeQueries.create(ctx.em(), sql);
    int parameter = match.bind(query, 1);
    if (cutoff != null) {
      query.setParameter(parameter, cutoff.timestamp());
    }
    return query;
  }

  @Override
  public Instant getDatabaseTime() {
    try {
      Object epochMillis =
          NativeQueries.create(ctx.em(), dialect.databaseTimeSql()).getSingleResult();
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
