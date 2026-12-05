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

final class MysqlJobCountOperations implements SqlJobCrudOperations.Counts {

  private final MysqlStoreContext ctx;

  MysqlJobCountOperations(MysqlStoreContext ctx) {
    this.ctx = ctx;
  }

  @Override
  public long countPendingJobs() {
    return countJobsByStatus(JobStatus.PENDING);
  }

  @Override
  public long countJobsByStatus(JobStatus status) {
    if (MysqlJobRowMapper.isLiveStatus(status)) {
      // language=MySQL
      String sql = "SELECT COUNT(*) FROM scheduler_job_queue WHERE status = ?";
      return ctx.countByNative(sql, status.name());
    }
    // language=MySQL
    String sql = "SELECT COUNT(*) FROM scheduler_job WHERE terminal_status = ?";
    return ctx.countByNative(sql, status.name());
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<JobStatus, Long> countJobsByStatuses() {
    // language=MySQL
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
    // language=MySQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE job_type = ? AND status IN ('PENDING','RUNNING')
        """;
    return ctx.countByNative(sql, jobType.name());
  }

  @Override
  public long countActiveNodes() {
    // language=MySQL
    String sql = "SELECT COUNT(*) FROM scheduler_node";
    return ctx.countByNative(sql);
  }

  @Override
  public long countReadyJobs(Instant now) {
    // language=MySQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE status = 'PENDING' AND scheduled_time <= ?
        """;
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
    // language=MySQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE job_type = 'BATCH_CHILD' AND status = 'PENDING'
        """;
    return ctx.countByNative(sql);
  }

  @Override
  public long countPendingJobsByPriority(JobPriority priority) {
    // language=MySQL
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
    // language=MySQL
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
    // language=MySQL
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
    // language=MySQL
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
  public long countJobsWithRetries() {
    // language=MySQL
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
    return ctx.doubleByNativeOrZero(sql, sinceTs, sinceTs, sinceTs, sinceTs);
  }

  @Override
  public double getAverageProcessingTime(Instant since) {
    // language=MySQL
    String sql =
        """
        SELECT COALESCE(AVG(execution_duration_ms), 0) FROM scheduler_job
        WHERE terminal_status = 'SUCCEEDED' AND execution_duration_ms IS NOT NULL
          AND terminated_at >= ?
        """;
    return ctx.doubleByNativeOrZero(sql, Timestamp.from(since));
  }

  @Override
  public double getAverageBatchSize(Instant since) {
    // language=MySQL
    String sql =
        """
        SELECT COALESCE(AVG(b.total_items), 0) FROM scheduler_batch b
        JOIN scheduler_job c ON c.job_id = b.batch_id
        LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
        WHERE COALESCE(q.updated_at, c.terminated_at) >= ?
        """;
    return ctx.doubleByNativeOrZero(sql, Timestamp.from(since));
  }

  @Override
  public Optional<Instant> getOldestPendingJobTime() {
    // language=MySQL
    String sql = "SELECT MIN(scheduled_time) FROM scheduler_job_queue WHERE status = 'PENDING'";
    List<?> results = NativeQueries.create(ctx.em(), sql).getResultList();
    if (results.isEmpty() || results.get(0) == null) {
      return Optional.empty();
    }
    Object val = results.get(0);
    if (val instanceof Timestamp ts) {
      return Optional.of(ts.toInstant());
    }
    return Optional.empty();
  }

  @Override
  public long getQueueWaitTimePercentile(double percentile) {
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
        ) ranked
        WHERE percentile_rank >= ?
        ORDER BY queue_wait_ms ASC
        LIMIT 1
        """;
    @SuppressWarnings("unchecked")
    List<Object> percentileResults =
        NativeQueries.create(ctx.em(), percentileSql).setParameter(1, percentile).getResultList();
    Object result = percentileResults.stream().findFirst().orElse(0L);
    return ((Number) result).longValue();
  }
}
