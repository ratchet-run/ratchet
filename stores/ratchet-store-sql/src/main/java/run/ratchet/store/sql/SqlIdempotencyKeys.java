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

import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.RowValues;

/** Permanent key reservations; callers must join the job creation transaction. */
public final class SqlIdempotencyKeys {
  private SqlIdempotencyKeys() {}

  public static Optional<UUID> find(AbstractSqlStoreContext ctx, String key) {
    try {
      List<?> rows =
          NativeQueries.create(
                  ctx.em(),
                  "SELECT original_job_id FROM scheduler_idempotency_key WHERE idempotency_key = ?")
              .setParameter(1, key)
              .getResultList();
      return rows.isEmpty() ? Optional.empty() : Optional.of(RowValues.uuidOrNull(rows.get(0)));
    } catch (RuntimeException failure) {
      throw ctx.translateTransientStoreException("find permanent idempotency key", failure);
    }
  }

  public static void reserve(
      AbstractSqlStoreContext ctx, List<JobEntity> jobs, Timestamp now, SqlDialectCodec dialect) {
    for (int start = 0; start < jobs.size(); start += 500) {
      List<JobEntity> chunk = jobs.subList(start, Math.min(start + 500, jobs.size()));
      var query = NativeQueries.create(ctx.em(), dialect.reservationInsert(chunk.size()));
      int parameter = 1;
      for (JobEntity job : chunk) {
        query.setParameter(parameter++, job.getIdempotencyKey());
        query.setParameter(parameter++, dialect.uuid(job.getId()));
        query.setParameter(parameter++, now);
      }
      query.executeUpdate();
    }
  }
}
