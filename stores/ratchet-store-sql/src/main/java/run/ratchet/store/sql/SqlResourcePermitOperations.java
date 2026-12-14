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

import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.PERMIT_NODE_ID;

import jakarta.persistence.NoResultException;
import jakarta.persistence.Query;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Predicate;
import run.ratchet.api.Nullable;
import run.ratchet.api.ResourceLimit;
import run.ratchet.store.entity.ResourceLimitEntity;
import run.ratchet.store.entity.ResourcePermitEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ResourcePermitStore.PermitSweepPage;

/** Shared permit sweep and resource configuration reads. */
public final class SqlResourcePermitOperations {
  private static final int CLEANUP_CHUNK_SIZE = 500;

  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;

  public SqlResourcePermitOperations(AbstractSqlStoreContext ctx, SqlDialectCodec codec) {
    this.ctx = ctx;
    this.codec = codec;
  }

  public PermitSweepPage sweepUnownedPermits(
      String nodeId, @Nullable UUID after, int limit, Predicate<UUID> workerUsesPermit) {
    try {
      return SqlResourcePermitSweep.sweep(
          ctx.em(), nodeId, after, limit, workerUsesPermit, codec::uuid);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("sweep unowned resource permits", e);
    }
  }

  @SuppressWarnings("unchecked")
  public List<String> findResourcesWithWaiters(@Nullable String after, int limit) {
    String page =
        switch (codec) {
          case MYSQL, POSTGRESQL -> "LIMIT ?";
          case ORACLE -> "FETCH FIRST ? ROWS ONLY";
          case SQLSERVER -> "OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY";
        };
    String sql =
        "SELECT DISTINCT resource_name FROM scheduler_resource_waiter\n"
            + (after == null ? "" : "WHERE resource_name > ?\n")
            + "ORDER BY resource_name "
            + page
            + "\n";
    try {
      Query query = NativeQueries.create(ctx.em(), sql);
      if (after != null) {
        query.setParameter(1, after);
        query.setParameter(2, limit);
      } else {
        query.setParameter(1, limit);
      }
      return query.getResultList();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find resources with waiters", e);
    }
  }

  public int deleteStaleWaiters(int limit) {
    String page =
        switch (codec) {
          case MYSQL, POSTGRESQL -> " LIMIT ?\n";
          case ORACLE -> " FETCH FIRST ? ROWS ONLY\n";
          case SQLSERVER -> "\nORDER BY w.job_id OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY\n";
        };
    String sql =
        """
        SELECT w.job_id, w.lease_until FROM scheduler_resource_waiter w
        LEFT JOIN scheduler_job_queue q ON q.job_id = w.job_id
        """
            + "WHERE q.job_id IS NULL OR q.status NOT IN ('PENDING', 'RUNNING', 'PAUSED')"
            + page;
    try {
      List<?> ids = NativeQueries.create(ctx.em(), sql).setParameter(1, limit).getResultList();
      int deleted = 0;
      // Fence on the observed lease so a subsequent renewal keeps its row.
      for (Object value : ids) {
        Object[] row = (Object[]) value;
        deleted += deleteStaleWaiter(row[0], row[1]);
      }
      return deleted;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete stale resource waiters", e);
    }
  }

  private int deleteStaleWaiter(Object jobId, Object leaseUntil) {
    String sql =
        """
        DELETE FROM scheduler_resource_waiter WHERE job_id = ? AND lease_until = ?
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, jobId)
        .setParameter(2, leaseUntil)
        .executeUpdate();
  }

  public void releasePermit(String resource, UUID jobId, long claimSeq) {
    try {
      String sql =
          """
          DELETE FROM scheduler_resource_permit WHERE id = ? AND resource_name = ? AND job_id = ?
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, codec.uuid(ResourcePermitEntity.idFor(resource, jobId, claimSeq)))
          .setParameter(2, resource)
          .setParameter(3, codec.uuid(jobId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("release resource permit", e);
    }
  }

  public int cleanupOrphanedPermits(List<String> staleNodeIds) {
    if (staleNodeIds.isEmpty()) {
      return 0;
    }
    try {
      int deleted = 0;
      for (int start = 0; start < staleNodeIds.size(); start += CLEANUP_CHUNK_SIZE) {
        List<String> chunk =
            staleNodeIds.subList(start, Math.min(start + CLEANUP_CHUNK_SIZE, staleNodeIds.size()));
        deleted += cleanupOrphanedPermitsChunk(chunk);
      }
      return deleted;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("cleanup orphaned permits", e);
    }
  }

  private int cleanupOrphanedPermitsChunk(List<String> staleNodeIds) {
    var stale = codec.exactTextKeys(PERMIT_NODE_ID, staleNodeIds);
    String sql =
        permitDeletePrefix()
            + """
            WHERE %s AND NOT EXISTS (
              SELECT 1 FROM scheduler_job_queue q
              WHERE q.job_id = p.job_id AND q.status = 'RUNNING' AND %s)
            """
                .formatted(stale.sql(), codec.exactTextColumnMatch("q.picked_by", "p.node_id"));
    Query query = NativeQueries.create(ctx.em(), sql);
    stale.bind(query, 1);
    return query.executeUpdate();
  }

  public int cleanupPermitsOfMissingNodes(ExclusiveMicrosecondCutoff bound) {
    String sql =
        permitDeletePrefix()
            + """
            WHERE p.acquired_at %s ? AND NOT EXISTS (
              SELECT 1 FROM scheduler_node n WHERE %s)
            AND NOT EXISTS (
              SELECT 1 FROM scheduler_job_queue q
              WHERE q.job_id = p.job_id AND q.status = 'RUNNING' AND %s)
            """
                .formatted(
                    bound.operator(),
                    codec.exactTextColumnMatch("n.node_id", "p.node_id"),
                    codec.exactTextColumnMatch("q.picked_by", "p.node_id"));
    return NativeQueries.create(ctx.em(), sql).setParameter(1, bound.timestamp()).executeUpdate();
  }

  private String permitDeletePrefix() {
    return codec == SqlDialectCodec.SQLSERVER
        ? "DELETE p FROM scheduler_resource_permit p\n"
        : "DELETE FROM scheduler_resource_permit p\n";
  }

  public int getPermitRetryDelay(String resource) {
    try {
      String sql = "SELECT retry_delay_ms FROM scheduler_resource_limit WHERE resource_name = ?";
      Object result =
          NativeQueries.create(ctx.em(), sql).setParameter(1, resource).getSingleResult();
      return ((Number) result).intValue();
    } catch (NoResultException e) {
      return ResourceLimitEntity.DEFAULT_RETRY_DELAY_MS;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("get permit retry delay", e);
    }
  }

  public Optional<ResourceLimit> findResourceLimit(String name) {
    try {
      String sql =
          """
          SELECT resource_name, max_concurrent, retry_delay_ms, description
          FROM scheduler_resource_limit WHERE resource_name = ?
          """;
      Object[] row =
          (Object[]) NativeQueries.create(ctx.em(), sql).setParameter(1, name).getSingleResult();
      return Optional.of(mapResourceLimit(row));
    } catch (NoResultException e) {
      return Optional.empty();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find resource limit", e);
    }
  }

  public List<ResourceLimit> listResourceLimits() {
    try {
      String sql =
          """
          SELECT resource_name, max_concurrent, retry_delay_ms, description
          FROM scheduler_resource_limit
          """;
      List<?> rows = NativeQueries.create(ctx.em(), sql).getResultList();
      List<ResourceLimit> limits = new ArrayList<>(rows.size());
      for (Object row : rows) {
        limits.add(mapResourceLimit((Object[]) row));
      }
      return limits;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("list resource limits", e);
    }
  }

  private static ResourceLimit mapResourceLimit(Object[] row) {
    return new ResourceLimit(
        (String) row[0],
        ((Number) row[1]).intValue(),
        Duration.ofMillis(((Number) row[2]).intValue()),
        (String) row[3]);
  }
}
