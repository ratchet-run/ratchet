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
package run.ratchet.store.mysql;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlCountScalars;

final class MysqlCountScalars extends SqlCountScalars {
  MysqlCountScalars(MysqlStoreContext ctx) {
    super(ctx);
  }

  @Override
  protected Instant oldestTime(Object value) {
    return value instanceof Timestamp ts ? ts.toInstant() : null;
  }

  @Override
  protected long countJobsByStatusSince(JobStatus status, Instant since) {
    if (MysqlJobRowMapper.isLiveStatus(status)) {
      // language=MySQL
      String sql =
          """
          SELECT COUNT(*) FROM scheduler_job_queue
          WHERE status = ? AND updated_at >= ?
          """;
      return ctx.countByNative(sql, status.name(), Timestamp.from(since));
    }
    // language=MySQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job
        WHERE terminal_status = ? AND terminated_at >= ?
        """;
    return ctx.countByNative(sql, status.name(), Timestamp.from(since));
  }

  @Override
  protected double getRetryRateStats(Instant since) {
    Timestamp sinceTs = Timestamp.from(since);
    // The floating-point literal makes division independent of div_precision_increment.
    // language=MySQL
    String sql =
        """
        SELECT COALESCE(
          ((SELECT COUNT(*) FROM scheduler_job_queue
              WHERE attempts > 0 AND updated_at >= ?)
           + (SELECT COUNT(*) FROM scheduler_job
              WHERE total_attempts > 0 AND terminated_at >= ?)) * 1e0
          / NULLIF(
            ((SELECT COUNT(*) FROM scheduler_job_queue WHERE updated_at >= ?)
             + (SELECT COUNT(*) FROM scheduler_job
                WHERE terminated_at >= ?)), 0), 0)
        """;
    return doubleByNativeOrZero(sql, sinceTs, sinceTs, sinceTs, sinceTs);
  }

  @Override
  protected double getAverageProcessingTime(Instant since) {
    // language=MySQL
    String sql =
        """
        SELECT COALESCE(AVG(execution_duration_ms), 0) FROM scheduler_job
        WHERE terminal_status = 'SUCCEEDED' AND execution_duration_ms IS NOT NULL
          AND terminated_at >= ?
        """;
    return doubleByNativeOrZero(sql, Timestamp.from(since));
  }

  @Override
  protected double getAverageBatchSize(Instant since) {
    // language=MySQL
    String sql =
        """
        SELECT COALESCE(AVG(b.total_items), 0) FROM scheduler_batch b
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
      throw new IllegalArgumentException("percentile must be in [0.0, 1.0]: " + percentile);
    }
    // language=MySQL
    String percentileSql =
        """
        SELECT queue_wait_ms
        FROM (
          SELECT queue_wait_ms, CUME_DIST() OVER (ORDER BY queue_wait_ms ASC) AS percentile_rank
          FROM scheduler_job
          WHERE queue_wait_ms IS NOT NULL AND terminal_status = 'SUCCEEDED'
            AND terminated_at >= ?
        ) ranked
        WHERE percentile_rank >= ?
        ORDER BY queue_wait_ms ASC
        LIMIT 1
        """;
    @SuppressWarnings("unchecked")
    List<Object> percentileResults =
        NativeQueries.create(ctx.em(), percentileSql)
            .setParameter(1, Timestamp.from(since))
            .setParameter(2, percentile)
            .getResultList();
    Object result = percentileResults.stream().findFirst().orElse(0L);
    return ((Number) result).longValue();
  }
}
