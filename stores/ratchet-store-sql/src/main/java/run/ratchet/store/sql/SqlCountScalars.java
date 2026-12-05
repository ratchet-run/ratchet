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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import run.ratchet.api.JobStatus;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.RowValues;

/** Dialect-specific scalar SQL, result decoding and parameter conversions for job counts. */
public abstract class SqlCountScalars {
  protected final AbstractSqlStoreContext ctx;

  protected SqlCountScalars(AbstractSqlStoreContext ctx) {
    this.ctx = ctx;
  }

  protected Timestamp readyCutoff(Instant now) {
    return Timestamp.from(now.truncatedTo(ChronoUnit.MICROS));
  }

  protected Instant runningCutoff(Instant threshold) {
    return Objects.requireNonNull(threshold);
  }

  protected Instant oldestTime(Object value) {
    return RowValues.instantOrNull(value);
  }

  protected abstract long countJobsByStatusSince(JobStatus status, Instant since);

  protected abstract double getRetryRateStats(Instant since);

  protected abstract double getAverageProcessingTime(Instant since);

  protected abstract double getAverageBatchSize(Instant since);

  protected abstract long getQueueWaitTimePercentile(double percentile);

  /**
   * Executes a trusted, package-local SQL scalar query, returning {@code 0.0} for a SQL NULL.
   * Callers must pass hard-coded SQL templates only; runtime values belong in {@code params}.
   */
  // Trusted compile-time SQL template; runtime values are bound via setParameter.
  @SuppressWarnings("SqlSourceToSinkFlow")
  protected final double doubleByNativeOrZero(String sql, Object... params) {
    try {
      var query = NativeQueries.create(ctx.em(), sql);
      for (int i = 0; i < params.length; i++) {
        query.setParameter(i + 1, params[i]);
      }
      Object result = query.getSingleResult();
      return result == null ? 0.0 : ((Number) result).doubleValue();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("scalar by native SQL", e);
    }
  }
}
