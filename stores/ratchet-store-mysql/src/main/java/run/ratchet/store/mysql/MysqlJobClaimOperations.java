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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.util.JobClaimSqlSupport;
import run.ratchet.store.util.RowValues;

final class MysqlJobClaimOperations implements JobClaimStore {

  private static final String EXECUTABLE_JOB_TYPE_FILTER =
      "job_type IN ('SINGLE','BATCH_CHILD','CHAIN_STEP','WORKFLOW_BRANCH')";

  private static final String CLAIM_SELECT_COLUMNS = ClaimColumn.selectClause();

  private final MysqlStoreContext ctx;
  private final SqlJobCrudOperations jobs;

  MysqlJobClaimOperations(MysqlStoreContext ctx, SqlJobCrudOperations jobs) {
    this.ctx = ctx;
    this.jobs = jobs;
  }

  // Both indexes remain eligible: priority order avoids sorting an unboosted backlog, while
  // due-time order can be cheaper for mostly-future queues or dynamic priority boosting.
  // language=MySQL
  static String buildClaimSql(
      String selectClause,
      String typeFilter,
      String executionTargetFilterSql,
      String tagFilterSql,
      String timeColumn,
      int boostInterval) {
    return """
    SELECT %s FROM scheduler_job_queue FORCE INDEX (idx_claim_executable, idx_claim_pending_priority)
    WHERE status = 'PENDING'
      AND %s <= NOW(3)
      AND %s%s%s
    ORDER BY %s
    LIMIT ?\
    """
        .formatted(
            selectClause,
            timeColumn,
            typeFilter,
            executionTargetFilterSql,
            tagFilterSql,
            buildMysqlBoostedOrderBy(timeColumn, boostInterval));
  }

  private static String buildMysqlBoostedOrderBy(String timeColumn, int boostInterval) {
    return JobClaimSqlSupport.buildBoostedOrderBy(
        timeColumn, "TIMESTAMPDIFF(MINUTE, " + timeColumn + ", NOW(3))", boostInterval);
  }

  @Override
  public Optional<ClaimState> currentClaim(UUID jobId) {
    return jobs.currentClaim(jobId);
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<JobEntity> claimNextBatch(int limit, String nodeId, NodeTagFilter tagFilter) {
    if (limit <= 0) {
      return List.of();
    }
    List<Object[]> candidateRows;
    try {
      candidateRows = selectClaimCandidates(limit, tagFilter);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("claim jobs select", e);
    }

    if (candidateRows.isEmpty()) {
      return List.of();
    }

    try {
      List<UUID> candidateIds = new ArrayList<>(candidateRows.size());
      for (Object[] row : candidateRows) {
        candidateIds.add(new ClaimRow(row).jobId());
      }
      long[] updated = batchClaimRowsJpa(candidateIds, nodeId, Instant.now(), candidateRows);

      List<UUID> claimedIds = new ArrayList<>(candidateIds.size());
      for (int i = 0; i < candidateIds.size(); i++) {
        if (updated[i] > 0) {
          claimedIds.add(candidateIds.get(i));
        }
      }
      if (claimedIds.isEmpty()) {
        return List.of();
      }
      return JobClaimSqlSupport.reorderById(
          jobs.findByIds(claimedIds), claimedIds, JobEntity::getId);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("claim jobs update", e);
    }
  }

  private List<Object[]> selectClaimCandidates(int limit, NodeTagFilter tagFilter) {
    return selectClaimCandidates(limit, null, tagFilter, null);
  }

  @SuppressWarnings("unchecked")
  private List<Object[]> selectClaimCandidates(
      int limit,
      JobExecutionType jobType,
      NodeTagFilter tagFilter,
      ExecutionTargetFilter executionTargetFilter) {
    int boostInterval = ctx.priorityBoostIntervalMinutes();
    String typeSql = jobType == null ? EXECUTABLE_JOB_TYPE_FILTER : "job_type = ?";
    String tagSql = JobClaimSqlSupport.buildTagFilterSql(tagFilter, "scheduler_job_queue");
    String targetSql =
        jobType == null
            ? ""
            : JobClaimSqlSupport.buildExecutionTargetFilterSql(
                executionTargetFilter, "execution_target");
    List<Object[]> claimed = new ArrayList<>();
    Set<UUID> selectedIds = new HashSet<>();
    // Range locking reads take next-key locks under REPEATABLE READ, including on an empty
    // queue. Discover candidates without locks, then lock their primary keys and recheck every
    // eligibility predicate against the current row. Move past locked candidates within this
    // call; bound work so a poller cannot scan an entire contended backlog in one transaction.
    int candidateOffset = 0;
    for (int page = 0; page < 16 && claimed.size() < limit; page++) {
      int remaining = limit - claimed.size();
      var candidates =
          NativeQueries.create(
              ctx.em(),
              buildClaimSql("job_id", typeSql, targetSql, tagSql, "scheduled_time", boostInterval)
                  + " OFFSET ?");
      int parameter = bindClaimFilters(candidates, jobType, executionTargetFilter, tagFilter, 1);
      if (boostInterval > 0) candidates.setParameter(parameter++, boostInterval);
      candidates.setParameter(parameter++, remaining);
      // Each preceding page requested the remaining capacity, so track the actual offset.
      candidates.setParameter(parameter, candidateOffset);
      List<?> ids = candidates.getResultList();
      if (ids.isEmpty()) break;
      candidateOffset += ids.size();
      String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
      var locked =
          NativeQueries.create(
              ctx.em(),
              "SELECT "
                  + CLAIM_SELECT_COLUMNS
                  + " FROM scheduler_job_queue FORCE INDEX (PRIMARY)"
                  + " WHERE job_id IN ("
                  + placeholders
                  + ") AND status = 'PENDING'"
                  + " AND scheduled_time <= NOW(3) AND "
                  + typeSql
                  + targetSql
                  + tagSql
                  + " FOR UPDATE SKIP LOCKED");
      parameter = 1;
      List<UUID> order = new ArrayList<>();
      for (Object id : ids) {
        UUID uuid = MysqlJobRowMapper.uuidOrNull(id);
        order.add(uuid);
        locked.setParameter(parameter++, UuidByteArrayConverter.toBytes(uuid));
      }
      bindClaimFilters(locked, jobType, executionTargetFilter, tagFilter, parameter);
      List<Object[]> rows = locked.getResultList();
      for (Object[] row :
          JobClaimSqlSupport.reorderById(rows, order, value -> new ClaimRow(value).jobId())) {
        // At READ COMMITTED, concurrent priority changes/inserts can shift an earlier page.
        if (selectedIds.add(new ClaimRow(row).jobId())) claimed.add(row);
      }
      if (ids.size() < remaining) break;
    }
    return claimed;
  }

  private int bindClaimFilters(
      Query query,
      JobExecutionType jobType,
      ExecutionTargetFilter executionTargetFilter,
      NodeTagFilter tagFilter,
      int parameter) {
    if (jobType != null) {
      query.setParameter(parameter++, jobType.name());
      parameter =
          JobClaimSqlSupport.bindExecutionTargetFilter(query, executionTargetFilter, parameter);
    }
    return JobClaimSqlSupport.bindTagFilter(query, tagFilter, parameter);
  }

  // SQL template is a compile-time constant defined in this package; runtime values are bound as
  // JDBC parameters via setParameter.
  @Override
  @SuppressWarnings({"unchecked", "SqlSourceToSinkFlow"})
  public List<JobClaimDto> claimNextBatchOptimized(
      JobExecutionType jobType,
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      ExecutionTargetFilter executionTargetFilter) {
    if (limit <= 0 || !MysqlJobRowMapper.isPollerExecutable(jobType)) {
      return List.of();
    }

    try {
      List<Object[]> rows =
          ctx.timedStoreOperation(
              "claim_lookup",
              () -> selectClaimCandidates(limit, jobType, tagFilter, executionTargetFilter),
              result -> result.isEmpty() ? "empty" : "hit");

      if (rows.isEmpty()) {
        return List.of();
      }

      return claimOptimizedRows(rows, nodeId);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("optimized claim", e);
    }
  }

  private List<JobClaimDto> claimOptimizedRows(List<Object[]> rows, String nodeId) {
    return ctx.timedStoreOperation(
        "claim_mark_running_batch",
        () -> {
          Instant now = Instant.now();
          List<UUID> jobIds = new ArrayList<>(rows.size());
          for (Object[] row : rows) {
            jobIds.add(new ClaimRow(row).jobId());
          }
          long[] updated = batchClaimRowsJpa(jobIds, nodeId, now, rows);
          List<JobClaimDto> claims = new ArrayList<>(rows.size());
          for (int i = 0; i < rows.size(); i++) {
            if (updated[i] <= 0) {
              continue;
            }
            ClaimRow row = new ClaimRow(rows.get(i));
            claims.add(
                new JobClaimDto(
                    jobIds.get(i),
                    JobStatus.RUNNING,
                    row.jobType(),
                    row.priority(),
                    row.scheduledTime(),
                    row.version(),
                    row.timeoutSeconds(),
                    nodeId,
                    now,
                    row.businessKey(),
                    row.attempts(),
                    row.maxRetries(),
                    row.executionTarget(),
                    row.dependsOn(),
                    updated[i]));
          }
          return claims;
        },
        claims -> claims.isEmpty() ? "miss" : "updated");
  }

  static List<String> claimSelectColumnNames() {
    return ClaimColumn.names();
  }

  static Map<String, Integer> claimSelectColumnIndexes() {
    return ClaimColumn.indexesByName();
  }

  static String claimSelectClause() {
    return CLAIM_SELECT_COLUMNS;
  }

  private enum ClaimColumn {
    JOB_ID("job_id"),
    STATUS("status"),
    JOB_TYPE("job_type"),
    PRIORITY("priority"),
    SCHEDULED_TIME("scheduled_time"),
    VERSION("version"),
    TIMEOUT_SEC("timeout_sec"),
    PICKED_BY("picked_by"),
    PICKED_AT("picked_at"),
    BUSINESS_KEY("business_key"),
    ATTEMPTS("attempts"),
    MAX_RETRIES("max_retries"),
    EXECUTION_TARGET("execution_target"),
    DEPENDS_ON("depends_on"),
    CLAIM_SEQ("claim_seq");

    private final String sqlName;

    ClaimColumn(String sqlName) {
      this.sqlName = sqlName;
    }

    static String selectClause() {
      return Arrays.stream(values())
          .map(ClaimColumn::selectExpression)
          .collect(Collectors.joining(", "));
    }

    static List<String> names() {
      return Arrays.stream(values()).map(ClaimColumn::sqlName).toList();
    }

    static Map<String, Integer> indexesByName() {
      Map<String, Integer> indexes = new HashMap<>(values().length);
      for (ClaimColumn column : values()) {
        indexes.put(column.sqlName(), column.ordinal());
      }
      return Map.copyOf(indexes);
    }

    String sqlName() {
      return sqlName;
    }

    String selectExpression() {
      if (this == DEPENDS_ON) {
        // Keep the hot queue as the only locking query block. The parent pointer is immutable cold
        // metadata and is needed only if hydration fails before a batch child can be loaded.
        return "(SELECT cold_job.depends_on FROM scheduler_job cold_job"
            + " WHERE cold_job.job_id = scheduler_job_queue.job_id) AS depends_on";
      }
      return sqlName;
    }
  }

  private record ClaimRow(Object[] values) {
    ClaimRow {
      Objects.requireNonNull(values, "values");
    }

    UUID jobId() {
      return MysqlJobRowMapper.uuidOrNull(value(ClaimColumn.JOB_ID));
    }

    JobExecutionType jobType() {
      return JobExecutionType.valueOf((String) value(ClaimColumn.JOB_TYPE));
    }

    JobPriority priority() {
      return MysqlJobRowMapper.safeJobPriority(number(ClaimColumn.PRIORITY).intValue());
    }

    Instant scheduledTime() {
      return RowValues.instantOrNull(value(ClaimColumn.SCHEDULED_TIME));
    }

    long claimSeq() {
      return number(ClaimColumn.CLAIM_SEQ).longValue();
    }

    int version() {
      return number(ClaimColumn.VERSION).intValue();
    }

    int timeoutSeconds() {
      return number(ClaimColumn.TIMEOUT_SEC).intValue();
    }

    String businessKey() {
      return (String) value(ClaimColumn.BUSINESS_KEY);
    }

    String executionTarget() {
      return (String) value(ClaimColumn.EXECUTION_TARGET);
    }

    UUID dependsOn() {
      return MysqlJobRowMapper.uuidOrNull(value(ClaimColumn.DEPENDS_ON));
    }

    int attempts() {
      return number(ClaimColumn.ATTEMPTS).intValue();
    }

    int maxRetries() {
      return number(ClaimColumn.MAX_RETRIES).intValue();
    }

    private Number number(ClaimColumn column) {
      return (Number) value(column);
    }

    private Object value(ClaimColumn column) {
      return values[column.ordinal()];
    }
  }

  private long[] batchClaimRowsJpa(
      List<UUID> jobIds, String nodeId, Instant now, List<Object[]> selectedRows) {
    Timestamp nowTs = Timestamp.from(now);
    try {
      String placeholders = String.join(",", Collections.nCopies(jobIds.size(), "?"));
      /*
       * MySQL has no PostgreSQL-style UPDATE ... RETURNING for claiming and hydrating rows in one
       * statement. The caller already holds candidate row locks from FOR UPDATE SKIP LOCKED, so every
       * locked candidate is still PENDING at UPDATE time and the affected-row count equals the
       * candidate count: the whole candidate set is claimed. A read-back SELECT is kept only as a
       * defensive fallback for the lock-impossible count mismatch, avoiding another read after
       * candidate discovery, primary-key locking, and this batch update.
       *
       * Keep the update on PRIMARY too. Near queue drain, MySQL can otherwise choose the pending
       * priority index even for a tiny ID set. Under REPEATABLE READ that locks unrelated pending
       * rows and reverses the primary/secondary lock order between competing claimers.
       */
      // language=MySQL
      String updateSql =
          """
          UPDATE scheduler_job_queue FORCE INDEX (PRIMARY)
          SET status = 'RUNNING', picked_by = ?, picked_at = ?, updated_at = ?,
              claim_seq = claim_seq + 1,
            version = version + 1
          WHERE job_id IN (%s) AND status = 'PENDING'
          ORDER BY job_id ASC
          """
              .formatted(placeholders);
      Query updateQuery = NativeQueries.create(ctx.em(), updateSql);
      int parameter = 1;
      updateQuery.setParameter(parameter++, nodeId);
      updateQuery.setParameter(parameter++, nowTs);
      updateQuery.setParameter(parameter++, nowTs);
      for (UUID id : jobIds) {
        updateQuery.setParameter(parameter++, UuidByteArrayConverter.toBytes(id));
      }
      int affected = updateQuery.executeUpdate();
      if (affected == jobIds.size()) {
        long[] claimed = new long[jobIds.size()];
        for (int i = 0; i < claimed.length; i++) {
          claimed[i] = new ClaimRow(selectedRows.get(i)).claimSeq() + 1;
        }
        return claimed;
      }

      // language=MySQL
      String selectSql =
          """
          SELECT job_id, claim_seq FROM scheduler_job_queue
          WHERE job_id IN (%s) AND status = 'RUNNING' AND picked_by = ?
          ORDER BY job_id ASC
          """
              .formatted(placeholders);
      Query selectQuery = NativeQueries.create(ctx.em(), selectSql);
      parameter = 1;
      for (UUID id : jobIds) {
        selectQuery.setParameter(parameter++, UuidByteArrayConverter.toBytes(id));
      }
      selectQuery.setParameter(parameter, nodeId);
      @SuppressWarnings("unchecked")
      List<?> claimedRows = selectQuery.getResultList();

      Map<UUID, Long> claimedSeqs = new HashMap<>(claimedRows.size());
      for (Object claimedRow : claimedRows) {
        Object[] stored = (Object[]) claimedRow;
        claimedSeqs.put(MysqlJobRowMapper.uuidOrNull(stored[0]), ((Number) stored[1]).longValue());
      }

      long[] updated = new long[jobIds.size()];
      for (int i = 0; i < jobIds.size(); i++) {
        updated[i] = claimedSeqs.getOrDefault(jobIds.get(i), 0L);
      }
      return updated;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("claim jobs", e);
    }
  }
}
