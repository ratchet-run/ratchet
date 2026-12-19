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
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.ChildResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.RowValues;

/** Shared SQL batch operations in the caller's transaction. */
public final class SqlBatchStatements {

  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec dialect;
  private final Function<Object, JobPayload> progressHookParser;
  private final String trueSql;
  private final String falseSql;

  public SqlBatchStatements(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec dialect,
      Function<Object, JobPayload> progressHookParser) {
    this.ctx = ctx;
    this.dialect = dialect;
    this.progressHookParser = progressHookParser;
    boolean booleanColumn =
        dialect == SqlDialectCodec.POSTGRESQL || dialect == SqlDialectCodec.ORACLE;
    this.trueSql = booleanColumn ? "TRUE" : "1";
    this.falseSql = booleanColumn ? "FALSE" : "0";
  }

  // Only fixed cursor and limit clauses are substituted. All caller values are bound.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public List<ChildResult> findSucceededChildResults(UUID batchId, UUID afterJobId, int limit) {
    if (limit <= 0) throw new IllegalArgumentException("limit must be positive");
    try {
      String cursor = afterJobId == null ? "" : " AND job_id > ?";
      String sql =
          """
          SELECT job_id, job_result, result_type FROM scheduler_job
          WHERE depends_on = ? AND job_type = 'BATCH_CHILD' AND terminal_status = 'SUCCEEDED'
          %s ORDER BY job_id %s
          """
              .formatted(cursor, rowLimit());
      var query = NativeQueries.create(ctx.em(), sql).setParameter(1, dialect.uuid(batchId));
      int parameter = 2;
      if (afterJobId != null) query.setParameter(parameter++, dialect.uuid(afterJobId));
      query.setParameter(parameter, limit);
      List<?> rows = query.getResultList();
      List<ChildResult> results = new ArrayList<>(rows.size());
      for (Object value : rows) {
        Object[] row = (Object[]) value;
        results.add(
            new ChildResult(
                RowValues.uuidOrNull(row[0]),
                RowValues.stringOrNull(row[1]),
                RowValues.stringOrNull(row[2])));
      }
      return results;
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("read batch partial results", ex);
    }
  }

  // The input list determines the placeholder count. All IDs are bound.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public List<BatchEntity> findBatchesByIds(List<UUID> batchIds) {
    if (batchIds == null || batchIds.isEmpty()) {
      return List.of();
    }
    String delimiter =
        dialect == SqlDialectCodec.MYSQL || dialect == SqlDialectCodec.ORACLE ? ", " : ",";
    String placeholders = String.join(delimiter, Collections.nCopies(batchIds.size(), "?"));
    String sql =
        """
        SELECT batch_id, total_items, completed_items, failed_items,
               completion_processed, version, progress_hook, reducer, fold_claimed_at, partition_set_id, generation
        FROM scheduler_batch
        WHERE batch_id IN (%s)
        """
            .formatted(placeholders);
    var query = NativeQueries.create(ctx.em(), sql);
    for (int i = 0; i < batchIds.size(); i++) {
      query.setParameter(i + 1, dialect.uuid(batchIds.get(i)));
    }
    @SuppressWarnings("unchecked")
    List<Object[]> rows = query.getResultList();
    List<BatchEntity> batches = new ArrayList<>(rows.size());
    for (Object[] row : rows) {
      batches.add(mapBatchRow(row));
    }
    return batches;
  }

  public BatchEntity mapBatchRow(Object[] row) {
    BatchEntity batch = new BatchEntity();
    batch.setId(RowValues.uuidOrNull(row[0]));
    batch.setTotalItems(((Number) row[1]).intValue());
    batch.setCompletedItems(((Number) row[2]).intValue());
    batch.setFailedItems(((Number) row[3]).intValue());
    Object processed = row[4];
    batch.setCompletionProcessed(
        processed instanceof Boolean value
            ? value
            : processed != null && ((Number) processed).intValue() != 0);
    batch.setVersion(row[5] == null ? null : ((Number) row[5]).intValue());
    batch.setProgressHook(progressHookParser.apply(row[6]));
    batch.setReducer(RowValues.stringOrNull(row[7]));
    batch.setFoldClaimedAt(RowValues.instantOrNull(row[8]));
    batch.setPartitionSetId(RowValues.uuidOrNull(row[9]));
    batch.setGeneration(row[10] == null ? null : ((Number) row[10]).intValue());
    return batch;
  }

  @SuppressWarnings("SqlSourceToSinkFlow")
  public boolean claimFold(UUID batchId, Instant now, Instant staleBefore) {
    try {
      // Include the floor only when the cutoff falls between stored timestamps.
      Instant cutoff =
          switch (dialect) {
            case MYSQL, SQLSERVER -> staleBefore.truncatedTo(ChronoUnit.MILLIS);
            case POSTGRESQL -> staleBefore.truncatedTo(ChronoUnit.MICROS);
            case ORACLE -> staleBefore;
          };
      String comparison =
          dialect != SqlDialectCodec.ORACLE && !cutoff.equals(staleBefore) ? "<=" : "<";
      String sql =
          """
          UPDATE scheduler_batch SET fold_claimed_at = ?
          WHERE batch_id = ? AND completion_processed = %s
            AND (fold_claimed_at IS NULL OR fold_claimed_at %s ?)
          """
              .formatted(falseSql, comparison);
      return NativeQueries.create(ctx.em(), sql)
              .setParameter(1, Timestamp.from(now))
              .setParameter(2, dialect.uuid(batchId))
              .setParameter(3, Timestamp.from(cutoff))
              .executeUpdate()
          == 1;
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("claim batch fold", ex);
    }
  }

  public Optional<BatchEntity> findManagedBatchById(UUID batchId) {
    BatchEntity batch = ctx.em().find(BatchEntity.class, batchId);
    if (batch != null && ctx.em().contains(batch)) {
      ctx.em().refresh(batch);
    }
    return Optional.ofNullable(batch);
  }

  /** Reads and locks the row until the caller's transaction completes. */
  @SuppressWarnings("SqlSourceToSinkFlow")
  public BatchProgress incrementCounterWithLock(UUID batchId, BatchCounter counter) {
    try {
      String selectSql =
          """
          SELECT completed_items, failed_items, total_items, progress_hook
          FROM scheduler_batch
          WHERE batch_id = ?
          FOR UPDATE
          """;
      Object[] locked =
          (Object[])
              NativeQueries.create(ctx.em(), selectSql)
                  .setParameter(1, dialect.uuid(batchId))
                  .getSingleResult();

      int newValue =
          switch (counter) {
            case COMPLETED -> BatchProgressRows.completedItems(locked) + 1;
            case FAILED -> BatchProgressRows.failedItems(locked) + 1;
          };
      String updateSql =
          "UPDATE scheduler_batch SET " + counter.columnName + " = ? WHERE batch_id = ?";
      NativeQueries.create(ctx.em(), updateSql)
          .setParameter(1, newValue)
          .setParameter(2, dialect.uuid(batchId))
          .executeUpdate();

      return switch (counter) {
        case COMPLETED ->
            BatchProgressRows.afterCompletedIncrement(batchId, locked, progressHookParser);
        case FAILED -> BatchProgressRows.afterFailedIncrement(batchId, locked, progressHookParser);
      };
    } catch (NoResultException e) {
      throw new IllegalStateException("Batch not found: " + batchId, e);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("increment batch counter", e);
    }
  }

  public static BatchProgress mapCounterResult(
      UUID batchId, Object result, Function<Object, JobPayload> progressHookParser) {
    if (!(result instanceof Object[] row)) {
      throw new IllegalStateException(
          "Expected batch progress row for batch "
              + batchId
              + " to be Object[] but was "
              + typeName(result));
    }
    if (row.length < 4) {
      throw new IllegalStateException(
          "Expected batch progress row for batch "
              + batchId
              + " to contain at least 4 columns but found "
              + row.length);
    }
    requireNumber(batchId, row, 0, "completed_items");
    requireNumber(batchId, row, 1, "failed_items");
    requireNumber(batchId, row, 2, "total_items");
    return BatchProgressRows.fromCurrentRow(batchId, row, progressHookParser);
  }

  private static void requireNumber(UUID batchId, Object[] row, int index, String columnName) {
    if (!(row[index] instanceof Number)) {
      throw new IllegalStateException(
          "Expected batch progress column "
              + columnName
              + " for batch "
              + batchId
              + " to be numeric but was "
              + typeName(row[index]));
    }
  }

  private static String typeName(Object value) {
    return value == null ? "null" : value.getClass().getName();
  }

  public enum BatchCounter {
    COMPLETED("completed_items", "completed counter"),
    FAILED("failed_items", "failed counter");

    private final String columnName;
    private final String operationName;

    BatchCounter(String columnName, String operationName) {
      this.columnName = columnName;
      this.operationName = operationName;
    }

    public String columnName() {
      return columnName;
    }

    public String operationName() {
      return operationName;
    }
  }

  public Optional<BatchMetricsEntity> findBatchMetrics(UUID batchId) {
    return Optional.ofNullable(ctx.em().find(BatchMetricsEntity.class, batchId));
  }

  @SuppressWarnings("SqlSourceToSinkFlow")
  public void closeBatch(UUID batchId) {
    try {
      String sql =
          """
          UPDATE scheduler_batch
          SET completion_processed = %s
          WHERE batch_id = ?
          """
              .formatted(trueSql);
      NativeQueries.create(ctx.em(), sql).setParameter(1, dialect.uuid(batchId)).executeUpdate();
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("close batch", ex);
    }
  }

  @SuppressWarnings("SqlSourceToSinkFlow")
  public boolean markBatchCompleteIfReady(UUID batchId) {
    String sql =
        """
        UPDATE scheduler_batch SET completion_processed = %s
        WHERE batch_id = ? AND completion_processed = %s
          AND (completed_items + failed_items) >= total_items
        """
            .formatted(trueSql, falseSql);
    return NativeQueries.create(ctx.em(), sql)
            .setParameter(1, dialect.uuid(batchId))
            .executeUpdate()
        > 0;
  }

  @SuppressWarnings("SqlSourceToSinkFlow")
  public List<UUID> findRecoverableBatchIds(int limit) {
    String order = dialect == SqlDialectCodec.SQLSERVER ? "ORDER BY (SELECT 1) " : "";
    String sql =
        """
        SELECT batch_id FROM scheduler_batch
        WHERE completion_processed = %s
          AND (completed_items + failed_items) >= total_items
        %s%s
        """
            .formatted(falseSql, order, rowLimit());
    List<?> rows = NativeQueries.create(ctx.em(), sql).setParameter(1, limit).getResultList();
    return rows.stream().map(RowValues::uuidOrNull).toList();
  }

  private String rowLimit() {
    return switch (dialect) {
      case MYSQL, POSTGRESQL -> "LIMIT ?";
      case ORACLE -> "FETCH FIRST ? ROWS ONLY";
      case SQLSERVER -> "OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY";
    };
  }

  public boolean updateBatchTotalItems(UUID batchId, int totalItems) {
    return NativeQueries.create(
                ctx.em(),
                """
                UPDATE scheduler_batch SET total_items = ?
                WHERE batch_id = ? AND total_items = ?
                """)
            .setParameter(1, totalItems)
            .setParameter(2, dialect.uuid(batchId))
            .setParameter(3, BatchEntity.OPEN_TOTAL_ITEMS)
            .executeUpdate()
        > 0;
  }

  public BatchMetricsEntity saveManagedBatchMetrics(BatchMetricsEntity metrics) {
    try {
      if (ctx.em().find(BatchMetricsEntity.class, metrics.getBatchId()) == null) {
        ctx.em().persist(metrics);
        return metrics;
      }
      return ctx.em().merge(metrics);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("save batch metrics", e);
    }
  }

  // The dialect supplies a fixed upsert statement. All metrics values are bound.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public BatchMetricsEntity saveNativeBatchMetrics(String sql, BatchMetricsEntity metrics) {
    Query query = NativeQueries.create(ctx.em(), sql);
    query.setParameter(1, dialect.uuid(metrics.getBatchId()));
    query.setParameter(2, metrics.getTotalDurationMs());
    query.setParameter(3, metrics.getChildExecutionMs());
    query.setParameter(4, metrics.getOverheadMs());
    query.setParameter(5, metrics.getChildCount());
    query.setParameter(6, metrics.getSuccessCount());
    query.setParameter(7, metrics.getFailureCount());
    query.setParameter(8, timestampOrNull(metrics.getStartedAt()));
    query.setParameter(9, timestampOrNull(metrics.getCompletedAt()));
    query.executeUpdate();
    return metrics;
  }

  private static Timestamp timestampOrNull(Instant instant) {
    return instant == null ? null : Timestamp.from(instant);
  }

  // Each dialect supplies its own clock, elapsed time, and null handling.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public void finalizeBatchMetrics(String sql, UUID batchId) {
    NativeQueries.create(ctx.em(), sql).setParameter(1, dialect.uuid(batchId)).executeUpdate();
  }

  public void addChildExecutionTime(UUID batchId, long durationMs) {
    String sql =
        """
        UPDATE scheduler_batch_metrics
        SET child_execution_ms = COALESCE(child_execution_ms, 0) + ?,
            success_count = success_count + 1
        WHERE batch_id = ?
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, durationMs)
        .setParameter(2, dialect.uuid(batchId))
        .executeUpdate();
  }

  public void updateBatchMetricsChildCount(UUID batchId, int childCount) {
    NativeQueries.create(
            ctx.em(), "UPDATE scheduler_batch_metrics SET child_count = ? WHERE batch_id = ?")
        .setParameter(1, childCount)
        .setParameter(2, dialect.uuid(batchId))
        .executeUpdate();
  }
}
