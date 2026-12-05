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
package run.ratchet.store.postgresql;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.util.RowValues;

final class PostgresqlJobCountOperations implements SqlJobCrudOperations.Counts {

  private final PostgresqlStoreContext ctx;

  PostgresqlJobCountOperations(PostgresqlStoreContext ctx) {
    this.ctx = ctx;
  }

  @Override
  public long countPendingJobs() {
    return countJobsByStatus(JobStatus.PENDING);
  }

  @Override
  public long countJobsByStatus(JobStatus status) {
    if (PostgresqlJobRowMapper.isLiveStatus(status)) {
      // language=PostgreSQL
      String sql = "SELECT COUNT(*) FROM scheduler_job_queue WHERE status = ?";
      return ctx.countByNative(sql, status.name());
    }
    // language=PostgreSQL
    String sql = "SELECT COUNT(*) FROM scheduler_job WHERE terminal_status = ?";
    return ctx.countByNative(sql, status.name());
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<JobStatus, Long> countJobsByStatuses() {
    // language=PostgreSQL
    String sql =
        """
        SELECT status, COUNT(*) FROM scheduler_job_queue
        GROUP BY status
        UNION ALL
        SELECT terminal_status, COUNT(*) FROM scheduler_job
        WHERE terminal_status IS NOT NULL
        GROUP BY terminal_status
        """;
    List<Object[]> rows = NativeQueries.create(ctx.em(), sql).getResultList();
    Map<JobStatus, Long> counts = new EnumMap<>(JobStatus.class);
    for (Object[] row : rows) {
      counts.merge(JobStatus.valueOf((String) row[0]), ((Number) row[1]).longValue(), Long::sum);
    }
    return counts;
  }

  @Override
  public long countActiveJobs(JobExecutionType jobType) {
    // language=PostgreSQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE job_type = ? AND status IN ('PENDING','RUNNING')
        """;
    return ctx.countByNative(sql, jobType.name());
  }

  @Override
  public long countActiveNodes() {
    // language=PostgreSQL
    String sql = "SELECT COUNT(*) FROM scheduler_node";
    return ctx.countByNative(sql);
  }

  @Override
  public long countReadyJobs(Instant now) {
    // language=PostgreSQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE status = 'PENDING' AND scheduled_time <= ?
        """;
    // Floor the bind so PostgreSQL's microsecond rounding cannot include a later row.
    return ctx.countByNative(sql, Timestamp.from(now.truncatedTo(ChronoUnit.MICROS)));
  }

  @Override
  public long countStuckJobs(Instant stuckThreshold) {
    return ctx.countRunningJobsPickedBefore(Objects.requireNonNull(stuckThreshold));
  }

  @Override
  public long countLongRunningJobs(Instant threshold) {
    return ctx.countRunningJobsPickedBefore(Objects.requireNonNull(threshold));
  }

  @Override
  public long countPendingBatchChildren() {
    // language=PostgreSQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE job_type = 'BATCH_CHILD' AND status = 'PENDING'
        """;
    return ctx.countByNative(sql);
  }

  @Override
  public long countPendingJobsByPriority(JobPriority priority) {
    // language=PostgreSQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE status = 'PENDING' AND priority = ?
        """;
    return ctx.countByNative(sql, priority.persistedCode());
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<JobPriority, Long> countPendingJobsByPriorities() {
    // language=PostgreSQL
    String sql =
        """
        SELECT priority, COUNT(*)
        FROM scheduler_job_queue
        WHERE status = 'PENDING'
        GROUP BY priority
        """;
    List<Object[]> rows = NativeQueries.create(ctx.em(), sql).getResultList();
    Map<JobPriority, Long> counts = new EnumMap<>(JobPriority.class);
    for (Object[] row : rows) {
      int persistedCode = ((Number) row[0]).intValue();
      JobPriority.findByPersistedCode(persistedCode)
          .ifPresent(priority -> counts.put(priority, ((Number) row[1]).longValue()));
    }
    return counts;
  }

  @Override
  public long countPendingJobsByType(JobExecutionType jobType) {
    // language=PostgreSQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE status = 'PENDING' AND job_type = ?
        """;
    return ctx.countByNative(sql, jobType.name());
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<JobExecutionType, Long> countPendingJobsByTypes() {
    // language=PostgreSQL
    String sql =
        """
        SELECT job_type, COUNT(*)
        FROM scheduler_job_queue
        WHERE status = 'PENDING'
        GROUP BY job_type
        """;
    List<Object[]> rows = NativeQueries.create(ctx.em(), sql).getResultList();
    Map<JobExecutionType, Long> counts = new EnumMap<>(JobExecutionType.class);
    for (Object[] row : rows) {
      counts.put(JobExecutionType.valueOf((String) row[0]), ((Number) row[1]).longValue());
    }
    return counts;
  }

  @Override
  public long countJobsByStatusSince(JobStatus status, Instant since) {
    if (PostgresqlJobRowMapper.isLiveStatus(status)) {
      // language=PostgreSQL
      String sql = "SELECT COUNT(*) FROM scheduler_job_queue WHERE status = ? AND updated_at >= ?";
      return ctx.countByNative(sql, status.name(), Timestamp.from(since));
    }
    // language=PostgreSQL
    String sql =
        "SELECT COUNT(*) FROM scheduler_job WHERE terminal_status = ? AND terminated_at >= ?";
    return ctx.countByNative(sql, status.name(), Timestamp.from(since));
  }

  @Override
  public long countJobsWithRetries() {
    // language=PostgreSQL
    String sql =
        """
        SELECT
          (SELECT COUNT(*) FROM scheduler_job_queue WHERE attempts > 0)
          + (SELECT COUNT(*) FROM scheduler_job WHERE total_attempts > 0)
        """;
    return ctx.countByNative(sql);
  }

  @Override
  public double getRetryRateStats(Instant since) {
    try {
      Timestamp sinceTs = Timestamp.from(since);
      // language=PostgreSQL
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
      Object result =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, sinceTs)
              .setParameter(2, sinceTs)
              .setParameter(3, sinceTs)
              .setParameter(4, sinceTs)
              .getSingleResult();
      return result == null ? 0.0 : ((Number) result).doubleValue();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("get retry rate stats", e);
    }
  }

  @Override
  public double getAverageProcessingTime(Instant since) {
    // language=PostgreSQL
    String sql =
        """
        SELECT COALESCE(AVG(execution_duration_ms), 0) FROM scheduler_job
        WHERE terminal_status = 'SUCCEEDED' AND execution_duration_ms IS NOT NULL
          AND terminated_at >= ?
        """;
    Object result =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, Timestamp.from(since))
            .getSingleResult();
    return result == null ? 0.0 : ((Number) result).doubleValue();
  }

  @Override
  public double getAverageBatchSize(Instant since) {
    // language=PostgreSQL
    String sql =
        """
        SELECT COALESCE(AVG(b.total_items), 0) FROM scheduler_batch b
        JOIN scheduler_job c ON c.job_id = b.batch_id
        LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
        WHERE COALESCE(q.updated_at, c.terminated_at) >= ?
        """;
    Object result =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, Timestamp.from(since))
            .getSingleResult();
    return result == null ? 0.0 : ((Number) result).doubleValue();
  }

  @SuppressWarnings("unchecked")
  @Override
  public Optional<Instant> getOldestPendingJobTime() {
    // language=PostgreSQL
    String sql = "SELECT MIN(scheduled_time) FROM scheduler_job_queue WHERE status = 'PENDING'";
    List<Object> results = NativeQueries.create(ctx.em(), sql).getResultList();
    if (results.isEmpty() || results.get(0) == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(RowValues.instantOrNull(results.get(0)));
  }

  @Override
  public long getQueueWaitTimePercentile(double percentile) {
    if (Double.isNaN(percentile) || percentile < 0.0 || percentile > 1.0) {
      throw new IllegalArgumentException("percentile must be in [0.0, 1.0], got: " + percentile);
    }
    // PERCENTILE_DISC (discrete) returns an actually-observed value by nearest-rank, matching the
    // MySQL CUME_DIST path and the Mongo sort+skip path. PERCENTILE_CONT would interpolate between
    // observed values and diverge from the other stores.
    // language=PostgreSQL
    String sql =
        """
        SELECT COALESCE(PERCENTILE_DISC(?) WITHIN GROUP (ORDER BY queue_wait_ms), 0)
        FROM scheduler_job WHERE queue_wait_ms IS NOT NULL
          AND terminal_status = 'SUCCEEDED'
        """;
    Object result =
        NativeQueries.create(ctx.em(), sql).setParameter(1, percentile).getSingleResult();
    return result == null ? 0L : ((Number) result).longValue();
  }
}
