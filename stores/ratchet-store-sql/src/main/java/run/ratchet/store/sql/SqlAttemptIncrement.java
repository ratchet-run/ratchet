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
import jakarta.persistence.Query;
import java.util.function.BiFunction;
import run.ratchet.api.Nullable;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.ClaimFence;

/** How a native fenced increment reports its new attempt number inside the caller's transaction. */
public final class SqlAttemptIncrement {
  private final String update;
  private final @Nullable BiFunction<AbstractSqlStoreContext, Object, Query> readback;
  private final boolean preparePostgresqlReturning;

  private SqlAttemptIncrement(
      String update,
      @Nullable BiFunction<AbstractSqlStoreContext, Object, Query> readback,
      boolean preparePostgresqlReturning) {
    this.update = update;
    this.readback = readback;
    this.preparePostgresqlReturning = preparePostgresqlReturning;
  }

  public static SqlAttemptIncrement returning(String sql) {
    return new SqlAttemptIncrement(sql, null, false);
  }

  public static SqlAttemptIncrement postgresqlReturning(String sql) {
    return new SqlAttemptIncrement(sql, null, true);
  }

  public static SqlAttemptIncrement updateThenRead(
      String update, BiFunction<AbstractSqlStoreContext, Object, Query> readback) {
    return new SqlAttemptIncrement(update, readback, false);
  }

  int execute(
      AbstractSqlStoreContext ctx, Object id, @Nullable Long claim, @Nullable Integer attempts) {
    String sql =
        update.formatted(
            claim == null ? "" : " AND claim_seq = ?", attempts == null ? "" : " AND attempts = ?");
    if (readback == null) {
      return ctx.timedStoreOperation(
          "increment_retry_attempt",
          () -> {
            try {
              Query query = boundUpdate(ctx, sql, id, claim, attempts);
              if (preparePostgresqlReturning) {
                query = NativeQueries.prepareReturning(ctx.em(), query, "scheduler_job_queue");
              }
              Object value = query.getSingleResult();
              return ((Number) value).intValue();
            } catch (NoResultException e) {
              return -1;
            }
          },
          value -> value > 0 ? "updated" : "miss");
    }
    Integer result =
        ctx.timedStoreOperation(
            "increment_retry_attempt",
            () -> {
              try {
                if (boundUpdate(ctx, sql, id, claim, attempts).executeUpdate() == 0) return null;
                Object value = readback.apply(ctx, id).getSingleResult();
                return ((Number) value).intValue();
              } catch (RuntimeException e) {
                throw ctx.translateTransientStoreException("increment retry attempt", e);
              }
            },
            value -> value == null ? "miss" : "updated");
    return result == null ? -1 : result;
  }

  private static Query boundUpdate(
      AbstractSqlStoreContext ctx,
      String sql,
      Object id,
      @Nullable Long claim,
      @Nullable Integer attempts) {
    return ClaimFence.bind(NativeQueries.create(ctx.em(), sql), claim, attempts, 2)
        .setParameter(1, id);
  }
}
