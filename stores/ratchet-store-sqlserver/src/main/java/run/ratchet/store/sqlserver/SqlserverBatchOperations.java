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
import org.jboss.logging.Logger;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.ChildResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.store.util.BatchProgressRows;
import run.ratchet.store.util.RowValues;

final class SqlserverBatchOperations implements BatchStore {

  private static final Logger log = Logger.getLogger(SqlserverBatchOperations.class);
  private static final JobPayloadConverter JOB_PAYLOAD_CONVERTER = new JobPayloadConverter();

  private final SqlserverStoreContext ctx;

  SqlserverBatchOperations(SqlserverStoreContext ctx) {
    this.ctx = ctx;
  }

  @Override
  public List<ChildResult> findSucceededChildResults(UUID batchId, UUID afterJobId, int limit) {
    if (limit <= 0) throw new IllegalArgumentException("limit must be positive");
    try {
      String cursor = afterJobId == null ? "" : " AND job_id > ?";
      String sql =
          """
          SELECT job_id, job_result, result_type FROM scheduler_job
          WHERE depends_on = ? AND job_type = 'BATCH_CHILD' AND terminal_status = 'SUCCEEDED'
          %s ORDER BY job_id OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY
          """
              .formatted(cursor);
      var query =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, UuidByteArrayConverter.toBytes(batchId));
      int parameter = 2;
      if (afterJobId != null)
        query.setParameter(parameter++, UuidByteArrayConverter.toBytes(afterJobId));
      query.setParameter(parameter, limit);
      List<?> rows = query.getResultList();
      List<ChildResult> results = new ArrayList<>(rows.size());
      for (Object value : rows) {
        Object[] row = (Object[]) value;
        results.add(
            new ChildResult(
                SqlserverJobRowMapper.uuidOrNull(row[0]),
                RowValues.stringOrNull(row[1]),
                RowValues.stringOrNull(row[2])));
      }
      return results;
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("read batch partial results", ex);
    }
  }

  @Override
  public boolean claimFold(UUID batchId, Instant now, Instant staleBefore) {
    try {
      // Stored claims use milliseconds. A fractional cutoff is strictly after its floor.
      Instant cutoff = staleBefore.truncatedTo(ChronoUnit.MILLIS);
      String comparison = cutoff.equals(staleBefore) ? "<" : "<=";
      return NativeQueries.create(
                  ctx.em(),
                  """
                  UPDATE scheduler_batch SET fold_claimed_at = ?
                  WHERE batch_id = ? AND completion_processed = 0
                    AND (fold_claimed_at IS NULL OR fold_claimed_at %s ?)
                  """
                      .formatted(comparison))
              .setParameter(1, Timestamp.from(now))
              .setParameter(2, UuidByteArrayConverter.toBytes(batchId))
              .setParameter(3, Timestamp.from(cutoff))
              .executeUpdate()
          == 1;
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("claim batch fold", ex);
    }
  }

  @Override
  public int cancelBatchChildren(UUID batchId) {
    try {
      return changeBatchChildren(batchId, "cancel");
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("cancel batch children", ex);
    }
  }

  @Override
  public int pauseBatchChildren(UUID batchId) {
    try {
      return changeBatchChildren(batchId, "pause");
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("pause batch children", ex);
    }
  }

  @Override
  public int resumeBatchChildren(UUID batchId) {
    try {
      return changeBatchChildren(batchId, "resume");
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("resume batch children", ex);
    }
  }

  private int changeBatchChildren(UUID batchId, String operation) {
    if (!operation.equals("cancel")) {
      // Hold the parent lock through the entire sweep, including repeated repair calls.
      List<?> parents =
          NativeQueries.create(
                  ctx.em(),
                  """
                  SELECT status FROM scheduler_job_queue WITH (UPDLOCK, ROWLOCK) WHERE job_id = ?
                  """)
              .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
              .getResultList();
      String expected = operation.equals("pause") ? "PAUSED" : "PENDING";
      if (parents.isEmpty() || !expected.equals(parents.get(0))) {
        return 0;
      }
    }
    String statuses =
        switch (operation) {
          case "cancel" -> "'PENDING', 'PAUSED', 'WAITING'";
          case "pause" -> "'PENDING'";
          default -> "'PAUSED'";
        };
    // Lock the parent first, then child queue rows by ascending primary key, never a status
    // index. ROWLOCK does not prevent escalation at about 5,000 locks; each 500-id page
    // stays below that threshold, but locks accumulate across pages until commit.
    // SQL Server rejects FORCESEEK on the target of an UPDATE or DELETE, so each write names an
    // alias and puts the hint on that alias in its FROM clause, as SqlserverJobDeleteOperations
    // does.
    int total = 0;
    // Cursor pages repeat from the first child until a pass changes nothing, catching children
    // returned to a matching status behind the cursor. Cancel is terminal. For pause/resume,
    // a RUNNING child may fail and retry to PENDING, but each candidate changes once: the reverse
    // operation and batch retry need the parent lock held here.
    byte[] cursor = null;
    int passStart = 0;
    while (true) {
      String selectSql =
          """
          SELECT TOP (500) c.job_id
          FROM scheduler_job c WITH (INDEX(idx_job_depends_on))
          INNER LOOP JOIN scheduler_job_queue q WITH (UPDLOCK, ROWLOCK, FORCESEEK (pk_scheduler_job_queue (job_id)))
            ON q.job_id = c.job_id
          WHERE c.depends_on = ? AND c.job_type = 'BATCH_CHILD' AND q.status IN (%s) %s
          ORDER BY c.job_id
          OPTION (FORCE ORDER)
          """
              .formatted(statuses, cursor == null ? "" : "AND c.job_id > ?");
      var selection =
          NativeQueries.create(ctx.em(), selectSql)
              .setParameter(1, UuidByteArrayConverter.toBytes(batchId));

      if (cursor != null) selection.setParameter(2, cursor);
      List<?> ids = selection.getResultList();
      if (ids.isEmpty()) {
        if (total == passStart) break;
        passStart = total;
        cursor = null;
        continue;
      }
      cursor = (byte[]) ids.get(ids.size() - 1);
      String placeholders = String.join(", ", Collections.nCopies(ids.size(), "?"));
      String sql;
      if (operation.equals("cancel")) {
        sql =
            """
            UPDATE c
            SET row_version = c.row_version + 1, terminal_status = 'CANCELED', canceled_claim_seq = NULL,
                terminated_at = SYSUTCDATETIME()
            FROM scheduler_job c WITH (ROWLOCK, FORCESEEK, INDEX(pk_scheduler_job))
            WHERE c.terminal_status IS NULL AND c.job_id IN (%s)
            """
                .formatted(placeholders);
      } else {
        String assignments =
            operation.equals("pause")
                ? "status = 'PAUSED', paused_from_status = 'PENDING', version = version + 1"
                : "status = COALESCE(paused_from_status, 'PENDING'), paused_from_status = NULL,"
                    + " version = version + 1";
        sql =
            """
            UPDATE q SET %s, updated_at = SYSUTCDATETIME()
            FROM scheduler_job_queue q WITH (ROWLOCK, FORCESEEK, INDEX(pk_scheduler_job_queue))
            WHERE q.job_id IN (%s)
            """
                .formatted(assignments, placeholders);
      }
      var update = NativeQueries.create(ctx.em(), sql);
      for (int i = 0; i < ids.size(); i++) {
        update.setParameter(i + 1, ids.get(i));
      }
      total += update.executeUpdate();
      if (operation.equals("cancel")) {
        for (String target :
            List.of(
                "q FROM scheduler_job_queue q"
                    + " WITH (ROWLOCK, FORCESEEK, INDEX(pk_scheduler_job_queue)) WHERE q.job_id",
                "r FROM scheduler_business_key_reservation r"
                    + " WITH (ROWLOCK, FORCESEEK, INDEX(idx_bk_owner)) WHERE r.owner_job_id")) {
          var delete =
              NativeQueries.create(ctx.em(), "DELETE " + target + " IN (" + placeholders + ")");
          for (int i = 0; i < ids.size(); i++) {
            delete.setParameter(i + 1, ids.get(i));
          }
          delete.executeUpdate();
        }
      }
    }
    if (operation.equals("cancel") && total > 0) {
      NativeQueries.create(
              ctx.em(),
              """
              UPDATE scheduler_batch SET failed_items = failed_items + ?
              WHERE batch_id = ?
              """)
          .setParameter(1, total)
          .setParameter(2, UuidByteArrayConverter.toBytes(batchId))
          .executeUpdate();
    }
    return total;
  }

  @Override
  public void closeBatch(UUID batchId) {
    try {
      NativeQueries.create(
              ctx.em(),
              """
              UPDATE scheduler_batch
              SET completion_processed = 1
              WHERE batch_id = ?
              """)
          .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
          .executeUpdate();
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("close batch", ex);
    }
  }

  @Override
  public BatchEntity saveBatch(BatchEntity batch) {
    // language=SQL Server
    String sql =
        """
        MERGE scheduler_batch WITH (HOLDLOCK) AS tgt
        USING (VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS BINARY(16)), ?))
          AS src(batch_id, total_items, completed_items, failed_items,
                 completion_processed, progress_hook, reducer, fold_claimed_at, partition_set_id, generation)
          ON tgt.batch_id = src.batch_id
        WHEN MATCHED THEN UPDATE SET
          total_items = src.total_items,
          completed_items = src.completed_items,
          failed_items = src.failed_items,
          completion_processed = src.completion_processed,
          progress_hook = src.progress_hook,
          reducer = src.reducer,
          fold_claimed_at = src.fold_claimed_at,
          partition_set_id = src.partition_set_id,
          generation = src.generation,
          version = tgt.version + 1
        WHEN NOT MATCHED THEN INSERT
          (batch_id, total_items, completed_items, failed_items,
           completion_processed, progress_hook, reducer, fold_claimed_at, partition_set_id, generation)
          VALUES (src.batch_id, src.total_items, src.completed_items, src.failed_items,
                  src.completion_processed, src.progress_hook, src.reducer, src.fold_claimed_at, src.partition_set_id, src.generation)
        OUTPUT inserted.batch_id, inserted.total_items, inserted.completed_items,
               inserted.failed_items, inserted.completion_processed, inserted.version,
               inserted.progress_hook, inserted.reducer, inserted.fold_claimed_at, inserted.partition_set_id, inserted.generation;
        """;
    Object row =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(batch.getId()))
            .setParameter(2, batch.getTotalItems())
            .setParameter(3, batch.getCompletedItems())
            .setParameter(4, batch.getFailedItems())
            .setParameter(5, Boolean.TRUE.equals(batch.getCompletionProcessed()))
            .setParameter(6, progressHookJson(batch.getProgressHook()))
            .setParameter(7, batch.getReducer())
            .setParameter(
                8,
                batch.getFoldClaimedAt() == null ? null : Timestamp.from(batch.getFoldClaimedAt()))
            .setParameter(
                9,
                batch.getPartitionSetId() == null
                    ? null
                    : UuidByteArrayConverter.toBytes(batch.getPartitionSetId()))
            .setParameter(10, batch.getGeneration())
            .getSingleResult();
    return row instanceof Object[] values ? mapBatchRow(values) : batch;
  }

  @Override
  public Optional<BatchEntity> findBatchById(UUID batchId) {
    BatchEntity batch = ctx.em().find(BatchEntity.class, batchId);
    refreshIfManaged(batch);
    return Optional.ofNullable(batch);
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<BatchEntity> findBatchesByIds(List<UUID> batchIds) {
    if (batchIds == null || batchIds.isEmpty()) {
      return List.of();
    }
    String placeholders = "?,".repeat(batchIds.size());
    // language=SQL Server
    String sql =
        """
        SELECT batch_id, total_items, completed_items, failed_items,
               completion_processed, version, progress_hook, reducer, fold_claimed_at, partition_set_id, generation
        FROM scheduler_batch
        WHERE batch_id IN (%s)
        """
            .formatted(placeholders.substring(0, placeholders.length() - 1));
    var query = NativeQueries.create(ctx.em(), sql);
    for (int i = 0; i < batchIds.size(); i++) {
      query.setParameter(i + 1, UuidByteArrayConverter.toBytes(batchIds.get(i)));
    }
    List<Object[]> rows = query.getResultList();
    List<BatchEntity> batches = new ArrayList<>(rows.size());
    for (Object[] row : rows) {
      batches.add(mapBatchRow(row));
    }
    return batches;
  }

  @Override
  public BatchProgress incrementCompletedAtomic(UUID batchId) {
    return incrementAtomic(batchId, BatchCounter.COMPLETED);
  }

  @Override
  public BatchProgress incrementFailedAtomic(UUID batchId) {
    return incrementAtomic(batchId, BatchCounter.FAILED);
  }

  private BatchProgress incrementAtomic(UUID batchId, BatchCounter counter) {
    // language=SQL Server
    String sql =
        String.format(
            """
            UPDATE scheduler_batch SET %1$s = %1$s + 1
            OUTPUT inserted.completed_items, inserted.failed_items, inserted.total_items,
                   inserted.progress_hook
            WHERE batch_id = ?
            """,
            counter.columnName);
    try {
      Object result =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
              .getSingleResult();
      return mapIncrementResult(batchId, result, this::parseProgressHook);
    } catch (NoResultException e) {
      throw new IllegalStateException("Batch not found: " + batchId, e);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("increment batch " + counter.operationName, e);
    }
  }

  static BatchProgress mapIncrementResult(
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

  @Override
  public boolean markBatchCompleteIfReady(UUID batchId) {
    // language=SQL Server
    String sql =
        """
        UPDATE scheduler_batch SET completion_processed = 1
        WHERE batch_id = ? AND completion_processed = 0
          AND (completed_items + failed_items) >= total_items
        """;
    int updated =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
            .executeUpdate();
    return updated > 0;
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<UUID> findRecoverableBatchIds(int limit) {
    // language=SQL Server
    String sql =
        """
        SELECT batch_id FROM scheduler_batch
        WHERE completion_processed = 0
          AND (completed_items + failed_items) >= total_items
        ORDER BY (SELECT 1) OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY
        """;
    List<?> results = NativeQueries.create(ctx.em(), sql).setParameter(1, limit).getResultList();
    return results.stream().map(SqlserverJobRowMapper::uuidOrNull).toList();
  }

  @Override
  public boolean updateBatchTotalItems(UUID batchId, int totalItems) {
    // language=SQL Server
    String sql = "UPDATE scheduler_batch SET total_items = ? WHERE batch_id = ?";
    int updated =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, totalItems)
            .setParameter(2, UuidByteArrayConverter.toBytes(batchId))
            .executeUpdate();
    return updated > 0;
  }

  @Override
  public BatchMetricsEntity saveBatchMetrics(BatchMetricsEntity metrics) {
    // language=SQL Server
    String sql =
        """
        MERGE scheduler_batch_metrics WITH (HOLDLOCK) AS tgt
        USING (VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?))
          AS src(batch_id, total_duration_ms, child_execution_ms, overhead_ms, child_count,
                 success_count, failure_count, started_at, completed_at)
          ON tgt.batch_id = src.batch_id
        WHEN MATCHED THEN UPDATE SET
          total_duration_ms = src.total_duration_ms,
          child_execution_ms = src.child_execution_ms,
          overhead_ms = src.overhead_ms,
          child_count = src.child_count,
          success_count = src.success_count,
          failure_count = src.failure_count,
          started_at = src.started_at,
          completed_at = src.completed_at,
          version = tgt.version + 1
        WHEN NOT MATCHED THEN INSERT
          (batch_id, total_duration_ms, child_execution_ms, overhead_ms, child_count,
           success_count, failure_count, started_at, completed_at)
          VALUES (src.batch_id, src.total_duration_ms, src.child_execution_ms, src.overhead_ms,
                  src.child_count, src.success_count, src.failure_count, src.started_at,
                  src.completed_at);
        """;
    Query query = NativeQueries.create(ctx.em(), sql);
    query.setParameter(1, UuidByteArrayConverter.toBytes(metrics.getBatchId()));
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

  @Override
  public Optional<BatchMetricsEntity> findBatchMetrics(UUID batchId) {
    return Optional.ofNullable(ctx.em().find(BatchMetricsEntity.class, batchId));
  }

  @Override
  public void addChildExecutionTime(UUID batchId, long durationMs) {
    // language=SQL Server
    String sql =
        """
        UPDATE scheduler_batch_metrics
        SET child_execution_ms = COALESCE(child_execution_ms, 0) + ?,
            success_count = success_count + 1
        WHERE batch_id = ?
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, durationMs)
        .setParameter(2, UuidByteArrayConverter.toBytes(batchId))
        .executeUpdate();
  }

  @Override
  public void finalizeBatchMetrics(UUID batchId) {
    // language=SQL Server
    String sql =
        """
        UPDATE scheduler_batch_metrics
        SET completed_at = SYSUTCDATETIME(),
            total_duration_ms = CASE WHEN started_at IS NOT NULL
              THEN DATEDIFF_BIG(MILLISECOND, started_at, SYSUTCDATETIME())
              ELSE NULL END,
            overhead_ms = CASE WHEN started_at IS NOT NULL AND child_execution_ms IS NOT NULL
              THEN DATEDIFF_BIG(MILLISECOND, started_at, SYSUTCDATETIME())
                   - child_execution_ms
              ELSE NULL END
        WHERE batch_id = ? AND completed_at IS NULL
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
        .executeUpdate();
  }

  @Override
  public void updateBatchMetricsChildCount(UUID batchId, int childCount) {
    // language=SQL Server
    String sql = "UPDATE scheduler_batch_metrics SET child_count = ? WHERE batch_id = ?";
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, childCount)
        .setParameter(2, UuidByteArrayConverter.toBytes(batchId))
        .executeUpdate();
  }

  private JobPayload parseProgressHook(Object jsonValue) {
    if (jsonValue == null) {
      return null;
    }
    try {
      return PayloadSerializerHolder.get().deserialize(jsonValue.toString(), JobPayload.class);
    } catch (IllegalArgumentException e) {
      log.warn("Failed to deserialize stored batch progress hook payload", e);
      throw new IllegalArgumentException("JobPayload deserialization error", e);
    }
  }

  private static Timestamp timestampOrNull(Instant instant) {
    return instant == null ? null : Timestamp.from(instant);
  }

  private BatchEntity mapBatchRow(Object[] row) {
    BatchEntity batch = new BatchEntity();
    batch.setId(SqlserverJobRowMapper.uuidOrNull(row[0]));
    batch.setTotalItems(((Number) row[1]).intValue());
    batch.setCompletedItems(((Number) row[2]).intValue());
    batch.setFailedItems(((Number) row[3]).intValue());
    batch.setCompletionProcessed(asBoolean(row[4]));
    batch.setVersion(row[5] == null ? null : ((Number) row[5]).intValue());
    batch.setProgressHook(parseProgressHook(row[6]));
    batch.setReducer(RowValues.stringOrNull(row[7]));
    batch.setFoldClaimedAt(RowValues.instantOrNull(row[8]));
    batch.setPartitionSetId(RowValues.uuidOrNull(row[9]));
    batch.setGeneration(row[10] == null ? null : ((Number) row[10]).intValue());
    return batch;
  }

  private static boolean asBoolean(Object value) {
    if (value instanceof Boolean bool) {
      return bool;
    }
    return value != null && ((Number) value).intValue() != 0;
  }

  private void refreshIfManaged(BatchEntity batch) {
    if (batch != null && ctx.em().contains(batch)) {
      ctx.em().refresh(batch);
    }
  }

  private String progressHookJson(JobPayload progressHook) {
    return JOB_PAYLOAD_CONVERTER.convertToDatabaseColumn(progressHook);
  }

  private enum BatchCounter {
    COMPLETED("completed_items", "completed counter"),
    FAILED("failed_items", "failed counter");

    private final String columnName;
    private final String operationName;

    BatchCounter(String columnName, String operationName) {
      this.columnName = columnName;
      this.operationName = operationName;
    }
  }
}
