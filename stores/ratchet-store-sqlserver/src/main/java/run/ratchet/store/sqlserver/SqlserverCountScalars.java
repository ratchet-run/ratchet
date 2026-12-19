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

import java.sql.Timestamp;
import java.time.Instant;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlCountScalars;

final class SqlserverCountScalars extends SqlCountScalars {
  SqlserverCountScalars(SqlserverStoreContext ctx) {
    super(ctx);
  }

  @Override
  protected Timestamp readyCutoff(Instant now) {
    return Timestamp.from(SqlserverTimestamps.floorMicros(now));
  }

  @Override
  protected long countJobsByStatusSince(JobStatus status, Instant since) {
    if (SqlserverJobRowMapper.isLiveStatus(status)) {
      // language=SQL Server
      String sql = "SELECT COUNT(*) FROM scheduler_job_queue WHERE status = ? AND updated_at >= ?";
      return ctx.countByNative(sql, status.name(), Timestamp.from(since));
    }
    // language=SQL Server
    String sql =
        "SELECT COUNT(*) FROM scheduler_job WHERE terminal_status = ? AND terminated_at >= ?";
    return ctx.countByNative(sql, status.name(), Timestamp.from(since));
  }

  @Override
  protected double getRetryRateStats(Instant since) {
    Timestamp sinceTs = Timestamp.from(since);
    // language=SQL Server
    String sql =
        """
        SELECT COALESCE(
          CAST(
            ((SELECT COUNT(*) FROM scheduler_job_queue
                WHERE attempts > 0 AND updated_at >= ?)
             + (SELECT COUNT(*) FROM scheduler_job
                WHERE total_attempts > 0 AND terminated_at >= ?))
            AS DOUBLE PRECISION)
          / NULLIF(
            ((SELECT COUNT(*) FROM scheduler_job_queue WHERE updated_at >= ?)
             + (SELECT COUNT(*) FROM scheduler_job
                WHERE terminated_at >= ?)), 0), 0)
        """;
    return doubleByNativeOrZero(sql, sinceTs, sinceTs, sinceTs, sinceTs);
  }

  @Override
  protected double getAverageProcessingTime(Instant since) {
    // language=SQL Server
    String sql =
        """
        SELECT COALESCE(AVG(CAST(execution_duration_ms AS DECIMAL(38, 6))), 0) FROM scheduler_job
        WHERE terminal_status = 'SUCCEEDED' AND execution_duration_ms IS NOT NULL
          AND terminated_at >= ?
        """;
    return doubleByNativeOrZero(sql, Timestamp.from(since));
  }

  @Override
  protected double getAverageBatchSize(Instant since) {
    // language=SQL Server
    String sql =
        """
        SELECT COALESCE(AVG(CAST(b.total_items AS DECIMAL(38, 6))), 0) FROM scheduler_batch b
        JOIN scheduler_job c ON c.job_id = b.batch_id
        LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
        WHERE COALESCE(q.updated_at, c.terminated_at) >= ?
          AND b.total_items < ?
        """;
    return doubleByNativeOrZero(sql, Timestamp.from(since), BatchEntity.ABANDONED_TOTAL_ITEMS);
  }

  @Override
  protected long getQueueWaitTimePercentile(double percentile, Instant since) {
    if (Double.isNaN(percentile) || percentile < 0.0 || percentile > 1.0) {
      throw new IllegalArgumentException("percentile must be in [0.0, 1.0], got: " + percentile);
    }
    // PERCENTILE_DISC (discrete) returns an actually-observed value by nearest-rank, matching the
    // MySQL CUME_DIST path and the Mongo sort+skip path. PERCENTILE_CONT would interpolate between
    // observed values and diverge from the other stores.
    // language=SQL Server
    String sql =
        """
        SELECT COALESCE(MAX(p), 0) FROM (
          SELECT PERCENTILE_DISC(?) WITHIN GROUP (ORDER BY queue_wait_ms) OVER () AS p
          FROM scheduler_job WHERE queue_wait_ms IS NOT NULL
            AND terminal_status = 'SUCCEEDED'
            AND terminated_at >= ?
        ) t
        """;
    Object result =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, percentile)
            .setParameter(2, Timestamp.from(since))
            .getSingleResult();
    return result == null ? 0L : ((Number) result).longValue();
  }
}
