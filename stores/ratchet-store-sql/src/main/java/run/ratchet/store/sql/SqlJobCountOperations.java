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
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.StatusClassifier;

/** Shared SQL counts and grouped queue analytics for the bundled relational stores. */
public final class SqlJobCountOperations implements SqlJobCrudOperations.Counts {
  private final AbstractSqlStoreContext ctx;
  private final SqlCountScalars scalars;

  public SqlJobCountOperations(SqlCountScalars scalars) {
    this.ctx = scalars.ctx;
    this.scalars = scalars;
  }

  @Override
  public long countPendingJobs() {
    return countJobsByStatus(JobStatus.PENDING);
  }

  @Override
  public long countJobsByStatus(JobStatus status) {
    if (StatusClassifier.isLiveStatus(status)) {
      // language=SQL
      String sql = "SELECT COUNT(*) FROM scheduler_job_queue WHERE status = ?";
      return ctx.countByNative(sql, status.name());
    }
    // language=SQL
    String sql = "SELECT COUNT(*) FROM scheduler_job WHERE terminal_status = ?";
    return ctx.countByNative(sql, status.name());
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<JobStatus, Long> countJobsByStatuses() {
    // language=SQL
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
    // language=SQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE job_type = ? AND status IN ('PENDING','RUNNING')
        """;
    return ctx.countByNative(sql, jobType.name());
  }

  @Override
  public long countActiveNodes() {
    // language=SQL
    String sql = "SELECT COUNT(*) FROM scheduler_node";
    return ctx.countByNative(sql);
  }

  @Override
  public long countReadyJobs(Instant now) {
    // language=SQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE status = 'PENDING' AND scheduled_time <= ?
        """;
    return ctx.countByNative(sql, scalars.readyCutoff(now));
  }

  @Override
  public long countStuckJobs(Instant stuckThreshold) {
    return countRunningJobsPickedBefore(scalars.runningCutoff(stuckThreshold));
  }

  @Override
  public long countLongRunningJobs(Instant threshold) {
    return countRunningJobsPickedBefore(scalars.runningCutoff(threshold));
  }

  /** Counts running jobs whose stored microsecond pickup time precedes the cutoff. */
  private long countRunningJobsPickedBefore(Instant threshold) {
    Instant floor = threshold == null ? null : threshold.truncatedTo(ChronoUnit.MICROS);
    // For a fractional cutoff, the floored microsecond itself is strictly before the cutoff.
    // An inclusive range avoids rounding up to a value outside the database timestamp range.
    String sql =
        floor == null || floor.equals(threshold)
            ? "SELECT COUNT(*) FROM scheduler_job_queue WHERE status = 'RUNNING' AND picked_at < ?"
            : "SELECT COUNT(*) FROM scheduler_job_queue WHERE status = 'RUNNING' AND picked_at <= ?";
    return ctx.countByNative(sql, floor == null ? null : Timestamp.from(floor));
  }

  @Override
  public long countPendingBatchChildren() {
    // language=SQL
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job_queue
        WHERE job_type = 'BATCH_CHILD' AND status = 'PENDING'
        """;
    return ctx.countByNative(sql);
  }

  @Override
  public long countPendingJobsByPriority(JobPriority priority) {
    // language=SQL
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
    // language=SQL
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
    // language=SQL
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
    // language=SQL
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
    return scalars.countJobsByStatusSince(status, since);
  }

  @Override
  public long countJobsWithRetries() {
    // language=SQL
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
    return scalars.getRetryRateStats(since);
  }

  @Override
  public double getAverageProcessingTime(Instant since) {
    return scalars.getAverageProcessingTime(since);
  }

  @Override
  public double getAverageBatchSize(Instant since) {
    return scalars.getAverageBatchSize(since);
  }

  @Override
  public Optional<Instant> getOldestPendingJobTime() {
    // language=SQL
    String sql = "SELECT MIN(scheduled_time) FROM scheduler_job_queue WHERE status = 'PENDING'";
    List<?> results = NativeQueries.create(ctx.em(), sql).getResultList();
    if (results.isEmpty() || results.get(0) == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(scalars.oldestTime(results.get(0)));
  }

  @Override
  public long getQueueWaitTimePercentile(double percentile) {
    return scalars.getQueueWaitTimePercentile(percentile);
  }
}
