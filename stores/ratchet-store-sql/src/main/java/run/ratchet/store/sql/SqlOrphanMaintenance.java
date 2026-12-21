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

import static run.ratchet.store.entity.JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.function.Function;
import run.ratchet.store.internal.NativeQueries;

/** Closes abandoned execution records. */
public final class SqlOrphanMaintenance {

  private SqlOrphanMaintenance() {}

  // The dialect supplies the update and its time conversion. Runtime values are bound below.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public static int closeStaleExecutions(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      String sql,
      Function<Instant, Timestamp> toCutoffTimestamp,
      Instant cutoff,
      int limit) {
    if (limit <= 0) {
      return 0;
    }
    try {
      ctx.flushBeforeNativeClear();
      int canceled =
          new SqlExecutionHistory(ctx, codec)
              .closeAbandonedCanceledExecutions(cutoff, Instant.now(), limit);
      int remaining = limit - canceled;
      if (remaining == 0) {
        ctx.em().clear();
        return canceled;
      }
      Timestamp cutoffTimestamp = toCutoffTimestamp.apply(cutoff);
      Query query = NativeQueries.create(ctx.em(), sql);
      query.setParameter(1, STALE_EXECUTION_ERROR_MESSAGE);
      // SQL Server puts TOP (?) ahead of its three cutoff predicates.
      int parameter = 2;
      if (codec == SqlDialectCodec.SQLSERVER) {
        query.setParameter(parameter++, remaining);
      }
      query.setParameter(parameter++, cutoffTimestamp);
      query.setParameter(parameter++, cutoffTimestamp);
      query.setParameter(parameter++, cutoffTimestamp);
      if (codec != SqlDialectCodec.SQLSERVER) {
        query.setParameter(parameter, remaining);
      }
      int closed = query.executeUpdate();
      ctx.em().clear();
      return canceled + closed;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("close stale executions", e);
    }
  }
}
