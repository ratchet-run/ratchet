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
package run.ratchet.store.oracle;

import jakarta.persistence.NoResultException;
import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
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
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.util.BatchProgressRows;
import run.ratchet.store.util.RowValues;

final class OracleBatchOperations implements BatchStore {

  private static final Logger log = Logger.getLogger(OracleBatchOperations.class);
  private static final JobPayloadConverter JOB_PAYLOAD_CONVERTER = new JobPayloadConverter();

  private final OracleStoreContext ctx;

  OracleBatchOperations(OracleStoreContext ctx) {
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
          %s ORDER BY job_id FETCH FIRST ? ROWS ONLY
          """
              .formatted(cursor);
      var query =
          NativeQueries.create(ctx.em(), sql).setParameter(1, UuidRawConverter.toBytes(batchId));
      int parameter = 2;
      if (afterJobId != null) query.setParameter(parameter++, UuidRawConverter.toBytes(afterJobId));
      query.setParameter(parameter, limit);
      List<?> rows = query.getResultList();
      List<ChildResult> results = new ArrayList<>(rows.size());
      for (Object value : rows) {
        Object[] row = (Object[]) value;
        results.add(
            new ChildResult(
                OracleJobRowMapper.uuidOrNull(row[0]),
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
      return NativeQueries.create(
                  ctx.em(),
                  """
                  UPDATE scheduler_batch SET fold_claimed_at = ?
                  WHERE batch_id = ? AND completion_processed = FALSE
                    AND (fold_claimed_at IS NULL OR fold_claimed_at < ?)
                  """)
              .setParameter(1, Timestamp.from(now))
              .setParameter(2, UuidRawConverter.toBytes(batchId))
              .setParameter(3, Timestamp.from(staleBefore))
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
                  SELECT status FROM scheduler_job_queue WHERE job_id = ? FOR UPDATE
                  """)
              .setParameter(1, UuidRawConverter.toBytes(batchId))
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
          SELECT q.job_id FROM scheduler_job_queue q JOIN scheduler_job c ON c.job_id = q.job_id
          WHERE c.depends_on = ? AND c.job_type = 'BATCH_CHILD' AND q.status IN (%s) AND q.job_id IN (
            SELECT job_id FROM (SELECT h.job_id FROM scheduler_job_queue h
            JOIN scheduler_job j ON j.job_id = h.job_id
            WHERE j.depends_on = ? AND j.job_type = 'BATCH_CHILD' AND h.status IN (%s) %s
            ORDER BY h.job_id) WHERE ROWNUM <= 500)
          ORDER BY q.job_id FOR UPDATE OF q.status
          """
              .formatted(statuses, statuses, cursor == null ? "" : "AND h.job_id > ?");
      var selection =
          NativeQueries.create(ctx.em(), selectSql)
              .setParameter(1, UuidRawConverter.toBytes(batchId));
      selection.setParameter(2, UuidRawConverter.toBytes(batchId));
      if (cursor != null) selection.setParameter(3, cursor);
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
            UPDATE scheduler_job SET row_version = row_version + 1, terminal_status = 'CANCELED', canceled_claim_seq = NULL, terminated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
            WHERE terminal_status IS NULL AND job_id IN (%s)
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
            UPDATE scheduler_job_queue SET %s, updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
            WHERE job_id IN (%s)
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
                "scheduler_job_queue WHERE job_id",
                "scheduler_business_key_reservation WHERE owner_job_id")) {
          var delete =
              NativeQueries.create(
                  ctx.em(), "DELETE FROM " + target + " IN (" + placeholders + ")");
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
          .setParameter(2, UuidRawConverter.toBytes(batchId))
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
              SET completion_processed = TRUE
              WHERE batch_id = ?
              """)
          .setParameter(1, UuidRawConverter.toBytes(batchId))
          .executeUpdate();
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("close batch", ex);
    }
  }

  @Override
  public BatchEntity saveBatch(BatchEntity batch) {
    try {
      // Oracle cannot bind a value over 32 KB inside a MERGE, so use update-then-insert.
      if (updateBatch(batch) == 0) {
        // language=Oracle
        String insertSql =
            """
            INSERT INTO scheduler_batch
              (total_items, completed_items, failed_items, completion_processed, progress_hook, reducer, fold_claimed_at, partition_set_id, generation, batch_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;
        bindBatch(insertSql, batch).executeUpdate();
      }
      ctx.em().flush();
      return findBatchById(batch.getId()).orElse(batch);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("save batch", e);
    }
  }

  private int updateBatch(BatchEntity batch) {
    // language=Oracle
    String sql =
        """
        UPDATE scheduler_batch
        SET total_items = ?, completed_items = ?, failed_items = ?, completion_processed = ?,
            progress_hook = ?, reducer = ?, fold_claimed_at = ?, partition_set_id = ?, generation = ?, version = version + 1
        WHERE batch_id = ?
        """;
    return bindBatch(sql, batch).executeUpdate();
  }

  private Query bindBatch(String sql, BatchEntity batch) {
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, batch.getTotalItems())
        .setParameter(2, batch.getCompletedItems())
        .setParameter(3, batch.getFailedItems())
        .setParameter(4, Boolean.TRUE.equals(batch.getCompletionProcessed()))
        .setParameter(5, progressHookJson(batch.getProgressHook()))
        .setParameter(6, batch.getReducer())
        .setParameter(
            7, batch.getFoldClaimedAt() == null ? null : Timestamp.from(batch.getFoldClaimedAt()))
        .setParameter(
            8,
            batch.getPartitionSetId() == null
                ? null
                : UuidRawConverter.toBytes(batch.getPartitionSetId()))
        .setParameter(9, batch.getGeneration())
        .setParameter(10, UuidRawConverter.toBytes(batch.getId()));
  }

  @Override
  public Optional<BatchEntity> findBatchById(UUID batchId) {
    BatchEntity batch = ctx.em().find(BatchEntity.class, batchId);
    refreshIfManaged(batch);
    return Optional.ofNullable(batch);
  }

  @Override
  public List<BatchEntity> findBatchesByIds(List<UUID> batchIds) {
    if (batchIds == null || batchIds.isEmpty()) {
      return List.of();
    }
    String placeholders = String.join(", ", Collections.nCopies(batchIds.size(), "?"));
    // language=Oracle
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
      query.setParameter(i + 1, UuidRawConverter.toBytes(batchIds.get(i)));
    }
    @SuppressWarnings("unchecked")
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
    try {
      // Oracle 8.0 does not support UPDATE ... RETURNING. Keep the row locked from the
      // snapshot read through the counter update so the returned BatchProgress reflects
      // the exact increment applied by this transaction.
      // language=Oracle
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
                  .setParameter(1, UuidRawConverter.toBytes(batchId))
                  .getSingleResult();

      int newValue = counter.nextValue(locked);
      // language=Oracle
      String updateSql =
          "UPDATE scheduler_batch SET " + counter.columnName + " = ? WHERE batch_id = ?";
      NativeQueries.create(ctx.em(), updateSql)
          .setParameter(1, newValue)
          .setParameter(2, UuidRawConverter.toBytes(batchId))
          .executeUpdate();

      return counter.progressAfterIncrement(batchId, locked, this::parseProgressHook);
    } catch (NoResultException e) {
      throw new IllegalStateException("Batch not found: " + batchId, e);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("increment batch counter", e);
    }
  }

  @Override
  public boolean markBatchCompleteIfReady(UUID batchId) {
    try {
      // language=Oracle
      String sql =
          """
          UPDATE scheduler_batch SET completion_processed = TRUE
          WHERE batch_id = ? AND completion_processed = FALSE
            AND (completed_items + failed_items) >= total_items
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, UuidRawConverter.toBytes(batchId))
              .executeUpdate();
      return updated > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("mark batch complete", e);
    }
  }

  @Override
  public List<UUID> findRecoverableBatchIds(int limit) {
    try {
      // language=Oracle
      String sql =
          """
          SELECT batch_id FROM scheduler_batch
          WHERE completion_processed = FALSE
            AND (completed_items + failed_items) >= total_items
          FETCH FIRST ? ROWS ONLY
          """;
      @SuppressWarnings("unchecked")
      List<?> results = NativeQueries.create(ctx.em(), sql).setParameter(1, limit).getResultList();
      return results.stream().map(OracleJobRowMapper::uuidOrNull).toList();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find recoverable batch ids", e);
    }
  }

  @Override
  public boolean updateBatchTotalItems(UUID batchId, int totalItems) {
    try {
      // language=Oracle
      String sql = "UPDATE scheduler_batch SET total_items = ? WHERE batch_id = ?";
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, totalItems)
              .setParameter(2, UuidRawConverter.toBytes(batchId))
              .executeUpdate();
      return updated > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("update batch total items", e);
    }
  }

  @Override
  public BatchMetricsEntity saveBatchMetrics(BatchMetricsEntity metrics) {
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

  @Override
  public Optional<BatchMetricsEntity> findBatchMetrics(UUID batchId) {
    return Optional.ofNullable(ctx.em().find(BatchMetricsEntity.class, batchId));
  }

  @Override
  public void addChildExecutionTime(UUID batchId, long durationMs) {
    try {
      // language=Oracle
      String sql =
          """
          UPDATE scheduler_batch_metrics
          SET child_execution_ms = COALESCE(child_execution_ms, 0) + ?,
              success_count = success_count + 1
          WHERE batch_id = ?
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, durationMs)
          .setParameter(2, UuidRawConverter.toBytes(batchId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("add child execution time", e);
    }
  }

  @Override
  public void finalizeBatchMetrics(UUID batchId) {
    try {
      // Oracle has no TIMESTAMPDIFF; compute elapsed milliseconds from the interval between
      // started_at and the UTC now via EXTRACT over its day/hour/minute/second components.
      String now = "CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)";
      String durMs =
          "TRUNC(EXTRACT(DAY FROM ("
              + now
              + " - started_at)) * 86400000"
              + " + EXTRACT(HOUR FROM ("
              + now
              + " - started_at)) * 3600000"
              + " + EXTRACT(MINUTE FROM ("
              + now
              + " - started_at)) * 60000"
              + " + EXTRACT(SECOND FROM ("
              + now
              + " - started_at)) * 1000)";
      // language=Oracle
      String sql =
          "UPDATE scheduler_batch_metrics"
              + " SET completed_at = "
              + now
              + ", total_duration_ms = "
              + durMs
              + ", overhead_ms = COALESCE("
              + durMs
              + " - child_execution_ms, 0)"
              + " WHERE batch_id = ? AND completed_at IS NULL";
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, UuidRawConverter.toBytes(batchId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("finalize batch metrics", e);
    }
  }

  @Override
  public void updateBatchMetricsChildCount(UUID batchId, int childCount) {
    try {
      // language=Oracle
      String sql = "UPDATE scheduler_batch_metrics SET child_count = ? WHERE batch_id = ?";
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, childCount)
          .setParameter(2, UuidRawConverter.toBytes(batchId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("update batch metrics child count", e);
    }
  }

  private void refreshIfManaged(BatchEntity batch) {
    if (batch != null && ctx.em().contains(batch)) {
      ctx.em().refresh(batch);
    }
  }

  private BatchEntity mapBatchRow(Object[] row) {
    BatchEntity batch = new BatchEntity();
    batch.setId(OracleJobRowMapper.uuidOrNull(row[0]));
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

  private String progressHookJson(JobPayload progressHook) {
    return JOB_PAYLOAD_CONVERTER.convertToDatabaseColumn(progressHook);
  }

  private JobPayload parseProgressHook(Object jsonValue) {
    if (jsonValue == null) {
      return null;
    }
    try {
      return PayloadSerializerHolder.get()
          .deserialize(RowValues.stringOrNull(jsonValue), JobPayload.class);
    } catch (IllegalArgumentException e) {
      log.warn("Failed to deserialize stored batch progress hook payload", e);
      throw new IllegalArgumentException("JobPayload deserialization error", e);
    }
  }

  private enum BatchCounter {
    COMPLETED("completed_items") {
      @Override
      int nextValue(Object[] row) {
        return BatchProgressRows.completedItems(row) + 1;
      }

      @Override
      BatchProgress progressAfterIncrement(
          UUID batchId, Object[] row, Function<Object, JobPayload> progressHookParser) {
        return BatchProgressRows.afterCompletedIncrement(batchId, row, progressHookParser);
      }
    },
    FAILED("failed_items") {
      @Override
      int nextValue(Object[] row) {
        return BatchProgressRows.failedItems(row) + 1;
      }

      @Override
      BatchProgress progressAfterIncrement(
          UUID batchId, Object[] row, Function<Object, JobPayload> progressHookParser) {
        return BatchProgressRows.afterFailedIncrement(batchId, row, progressHookParser);
      }
    };

    private final String columnName;

    BatchCounter(String columnName) {
      this.columnName = columnName;
    }

    abstract int nextValue(Object[] row);

    abstract BatchProgress progressAfterIncrement(
        UUID batchId, Object[] row, Function<Object, JobPayload> progressHookParser);
  }
}
