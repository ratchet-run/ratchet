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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.sql.JobClaimSqlSupport;
import run.ratchet.store.sql.SqlClaimRow;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobReadOperations;
import run.ratchet.store.util.StatusClassifier;

final class PostgresqlJobClaimOperations implements JobClaimStore {

  static final String EXECUTABLE_JOB_TYPE_FILTER =
      "job_type IN ('SINGLE','BATCH_CHILD','CHAIN_STEP','WORKFLOW_BRANCH')";

  private static final String CLAIM_SELECT_COLUMNS = SqlClaimRow.selectClause();

  private final PostgresqlStoreContext ctx;
  private final SqlJobReadOperations reads;

  PostgresqlJobClaimOperations(PostgresqlStoreContext ctx, SqlJobReadOperations reads) {
    this.ctx = ctx;
    this.reads = reads;
  }

  // Overdue minutes since the row was due: EXTRACT(EPOCH ...) is seconds, /60 converts to minutes.
  private static String pgOverdueMinutes(String timeColumn) {
    return "EXTRACT(EPOCH FROM (statement_timestamp() - " + timeColumn + "))/60";
  }

  /**
   * Selects due PENDING rows in effective-priority order with {@code FOR UPDATE SKIP LOCKED}. The
   * caller transitions the locked rows to RUNNING via a separate UPDATE; the priority ordering
   * established here is preserved through that UPDATE because the caller iterates the SELECT rows
   * directly. {@code UPDATE…RETURNING} from a CTE would emit rows in heap order instead.
   *
   * <p>Placeholder order: typeFilter params → executionTargetFilter params → tagFilter params →
   * boostInterval (if &gt; 0) → limit.
   */
  // language=PostgreSQL
  private static String buildQueueSelectSql(
      String selectColumns,
      String typeFilter,
      String executionTargetFilterSql,
      String tagFilterSql,
      String timeColumn,
      int boostInterval) {
    return """
    SELECT %s
    FROM scheduler_job_queue
    WHERE status = 'PENDING'
      AND %s <= statement_timestamp()
      AND %s%s%s
    ORDER BY %s
    LIMIT ?
    FOR UPDATE SKIP LOCKED
    """
        .formatted(
            selectColumns,
            timeColumn,
            typeFilter,
            executionTargetFilterSql,
            tagFilterSql,
            JobClaimSqlSupport.buildBoostedOrderBy(
                timeColumn, pgOverdueMinutes(timeColumn), boostInterval));
  }

  // language=PostgreSQL
  private static String buildHydratedQueueSelectSql(
      String selectColumns,
      String typeFilter,
      String tagFilterSql,
      String timeColumn,
      int boostInterval) {
    return """
    SELECT %s
    FROM scheduler_job c
    JOIN scheduler_job_queue q ON q.job_id = c.job_id
    WHERE q.status = 'PENDING'
      AND %s <= statement_timestamp()
      AND %s%s
    ORDER BY %s
    LIMIT ?
    FOR UPDATE SKIP LOCKED
    """
        .formatted(
            selectColumns,
            timeColumn,
            typeFilter,
            tagFilterSql,
            JobClaimSqlSupport.buildBoostedOrderBy(
                timeColumn, pgOverdueMinutes(timeColumn), boostInterval, "q."));
  }

  // SQL template is a compile-time constant defined in this package; runtime values are bound as
  // JDBC parameters via setParameter.
  @Override
  public Optional<ClaimState> currentClaim(UUID jobId) {
    return reads.currentClaim(jobId);
  }

  @Override
  @SuppressWarnings("SqlSourceToSinkFlow")
  public List<JobEntity> claimNextBatch(int limit, String nodeId, NodeTagFilter tagFilter) {
    if (limit <= 0) {
      return List.of();
    }
    try {
      int boostInterval = ctx.priorityBoostIntervalMinutes();
      String tagSql = JobClaimSqlSupport.buildTagFilterSql(tagFilter, "q");
      Query selectQuery =
          NativeQueries.create(
              ctx.em(),
              buildHydratedQueueSelectSql(
                  PostgresqlJobRowMapper.hydrationSelect(),
                  "q.job_type IN ('SINGLE','BATCH_CHILD','CHAIN_STEP','WORKFLOW_BRANCH')",
                  tagSql,
                  "q.scheduled_time",
                  boostInterval));
      int parameter = 1;
      parameter = JobClaimSqlSupport.bindTagFilter(selectQuery, tagFilter, parameter);
      if (boostInterval > 0) {
        selectQuery.setParameter(parameter++, boostInterval);
      }
      selectQuery.setParameter(parameter, limit);
      @SuppressWarnings("unchecked")
      List<Object[]> rows =
          ctx.timedStoreOperation(
              "claim_lookup",
              selectQuery::getResultList,
              result -> result.isEmpty() ? "empty" : "hit");
      if (rows.isEmpty()) {
        return List.of();
      }
      List<JobEntity> ordered = reads.hydrateRowsWithTags(rows);
      List<UUID> ids = new ArrayList<>(ordered.size());
      for (JobEntity job : ordered) {
        ids.add(job.getId());
      }
      Instant now = Instant.now();
      markPendingClaimsRunning(ids, nodeId, now);
      for (JobEntity job : ordered) {
        job.setClaimSeq(job.getClaimSeq() + 1);
        job.setStatus(JobStatus.RUNNING);
        job.setPickedBy(nodeId);
        job.setPickedAt(now);
        job.setExecutionStartTime(now);
      }
      return ordered;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("claim jobs", e);
    }
  }

  // SQL template is a compile-time constant defined in this package; runtime values are bound as
  // JDBC parameters via setParameter.
  @Override
  @SuppressWarnings("SqlSourceToSinkFlow")
  public List<JobClaimDto> claimNextBatchOptimized(
      JobExecutionType jobType,
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      ExecutionTargetFilter executionTargetFilter) {
    if (limit <= 0 || !StatusClassifier.isPollerExecutable(jobType)) {
      return List.of();
    }
    try {
      int boostInterval = ctx.priorityBoostIntervalMinutes();
      String tagSql = JobClaimSqlSupport.buildTagFilterSql(tagFilter, "scheduler_job_queue");
      String executionTargetSql =
          JobClaimSqlSupport.buildExecutionTargetFilterSql(
              executionTargetFilter, "execution_target", SqlDialectCodec.POSTGRESQL);
      Query selectQuery =
          NativeQueries.create(
              ctx.em(),
              buildQueueSelectSql(
                  CLAIM_SELECT_COLUMNS,
                  "job_type = ?",
                  executionTargetSql,
                  tagSql,
                  "scheduled_time",
                  boostInterval));
      int parameter = 1;
      selectQuery.setParameter(parameter++, jobType.name());
      parameter =
          JobClaimSqlSupport.bindExecutionTargetFilter(
              selectQuery, executionTargetFilter, parameter);
      parameter = JobClaimSqlSupport.bindTagFilter(selectQuery, tagFilter, parameter);
      if (boostInterval > 0) {
        selectQuery.setParameter(parameter++, boostInterval);
      }
      selectQuery.setParameter(parameter, limit);
      @SuppressWarnings("unchecked")
      List<Object[]> rows = selectQuery.getResultList();
      if (rows.isEmpty()) {
        return List.of();
      }

      List<UUID> ids = new ArrayList<>(rows.size());
      for (Object[] row : rows) {
        ids.add(new SqlClaimRow(row).jobId());
      }
      return claimOptimizedRows(rows, ids, nodeId);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("optimized claim", e);
    }
  }

  private List<JobClaimDto> claimOptimizedRows(List<Object[]> rows, List<UUID> ids, String nodeId) {
    return ctx.timedStoreOperation(
        "claim_mark_running_batch",
        () -> {
          Instant now = Instant.now();
          markPendingClaimsRunning(ids, nodeId, now);

          List<JobClaimDto> claims = new ArrayList<>(rows.size());
          for (int i = 0; i < rows.size(); i++) {
            SqlClaimRow row = new SqlClaimRow(rows.get(i));
            claims.add(row.toClaim(ids.get(i), nodeId, now));
          }
          return claims;
        },
        claims -> claims.isEmpty() ? "miss" : "updated");
  }

  static String claimSelectClause() {
    return CLAIM_SELECT_COLUMNS;
  }

  private void markPendingClaimsRunning(List<UUID> ids, String nodeId, Instant now) {
    String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
    // language=PostgreSQL
    String sql =
        """
        UPDATE scheduler_job_queue
        SET status = 'RUNNING',
            picked_by = ?,
            picked_at = ?,
            updated_at = ?,
            claim_seq = claim_seq + 1,
            version = version + 1
        WHERE job_id IN (%s) AND status = 'PENDING'
        """
            .formatted(placeholders);
    Query query = NativeQueries.create(ctx.em(), sql);
    Timestamp nowTs = Timestamp.from(now);
    JobClaimSqlSupport.bindMarkRunning(query, nodeId, nowTs, ids, SqlDialectCodec.POSTGRESQL);
    query.executeUpdate();
  }
}
