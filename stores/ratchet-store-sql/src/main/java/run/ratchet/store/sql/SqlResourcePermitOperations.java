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

import jakarta.persistence.NoResultException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Predicate;
import run.ratchet.api.Nullable;
import run.ratchet.api.ResourceLimit;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.ResourceLimitEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ResourcePermitStore.PermitSweepPage;

/** Shared permit sweep and resource configuration reads. */
public final class SqlResourcePermitOperations {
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
