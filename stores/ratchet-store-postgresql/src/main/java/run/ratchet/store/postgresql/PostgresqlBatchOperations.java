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

import jakarta.persistence.NoResultException;
import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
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
import run.ratchet.store.sql.SqlBatchStatements;
import run.ratchet.store.sql.SqlBatchStatements.BatchCounter;
import run.ratchet.store.sql.SqlDialectCodec;

final class PostgresqlBatchOperations implements BatchStore {

  private static final Logger log = Logger.getLogger(PostgresqlBatchOperations.class);
  private static final JobPayloadConverter JOB_PAYLOAD_CONVERTER = new JobPayloadConverter();

  private final PostgresqlStoreContext ctx;
  private final SqlBatchStatements statements;

  PostgresqlBatchOperations(PostgresqlStoreContext ctx) {
    this.ctx = ctx;
    this.statements =
        new SqlBatchStatements(ctx, SqlDialectCodec.POSTGRESQL, this::parseProgressHook);
  }

  @Override
  public List<ChildResult> findSucceededChildResults(UUID batchId, UUID afterJobId, int limit) {
    return statements.findSucceededChildResults(batchId, afterJobId, limit);
  }

  @Override
  public boolean claimFold(UUID batchId, Instant now, Instant staleBefore) {
    return statements.claimFold(batchId, now, staleBefore);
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
              .setParameter(1, batchId)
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
    UUID cursor = null;
    int passStart = 0;
    while (true) {
      String selectSql =
          """
          SELECT q.job_id FROM scheduler_job_queue q JOIN scheduler_job c ON c.job_id = q.job_id
          WHERE c.depends_on = ? AND c.job_type = 'BATCH_CHILD' AND q.status IN (%s) %s
          ORDER BY q.job_id LIMIT 500 FOR UPDATE OF q
          """
              .formatted(statuses, cursor == null ? "" : "AND q.job_id > ?");
      var selection = NativeQueries.create(ctx.em(), selectSql).setParameter(1, batchId);
      if (cursor != null) selection.setParameter(2, cursor);
      List<?> ids = selection.getResultList();
      if (ids.isEmpty()) {
        if (total == passStart) break;
        passStart = total;
        cursor = null;
        continue;
      }
      cursor = PostgresqlJobRowMapper.uuidOrNull(ids.get(ids.size() - 1));
      String placeholders = String.join(", ", Collections.nCopies(ids.size(), "?"));
      String sql;
      if (operation.equals("cancel")) {
        sql =
            """
            UPDATE scheduler_job c
            SET row_version = row_version + 1, terminal_status = 'CANCELED',
                claim_seq = q.claim_seq, canceled_claim_seq = NULL, terminated_at = statement_timestamp()
            FROM scheduler_job_queue q
            WHERE q.job_id = c.job_id AND c.terminal_status IS NULL AND c.job_id IN (%s)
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
            UPDATE scheduler_job_queue SET %s, updated_at = statement_timestamp()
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
          .setParameter(2, batchId)
          .executeUpdate();
    }
    return total;
  }

  @Override
  public void closeBatch(UUID batchId) {
    statements.closeBatch(batchId);
  }

  @Override
  public BatchEntity saveBatch(BatchEntity batch) {
    // language=PostgreSQL
    String sql =
        """
        INSERT INTO scheduler_batch
          (batch_id, total_items, completed_items, failed_items,
           completion_processed, progress_hook, reducer, fold_claimed_at, partition_set_id, generation)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (batch_id) DO UPDATE SET
          total_items = EXCLUDED.total_items,
          completed_items = EXCLUDED.completed_items,
          failed_items = EXCLUDED.failed_items,
          completion_processed = EXCLUDED.completion_processed,
          progress_hook = EXCLUDED.progress_hook,
          reducer = EXCLUDED.reducer,
          fold_claimed_at = EXCLUDED.fold_claimed_at,
          partition_set_id = EXCLUDED.partition_set_id,
          generation = EXCLUDED.generation,
          version = scheduler_batch.version + 1
        RETURNING batch_id, total_items, completed_items, failed_items,
                  completion_processed, version, progress_hook, reducer, fold_claimed_at, partition_set_id, generation
        """;
    Query query =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, batch.getId())
            .setParameter(2, batch.getTotalItems())
            .setParameter(3, batch.getCompletedItems())
            .setParameter(4, batch.getFailedItems())
            .setParameter(5, Boolean.TRUE.equals(batch.getCompletionProcessed()))
            .setParameter(6, progressHookJson(batch.getProgressHook()))
            .setParameter(7, batch.getReducer())
            .setParameter(
                8,
                batch.getFoldClaimedAt() == null ? null : Timestamp.from(batch.getFoldClaimedAt()))
            .setParameter(9, batch.getPartitionSetId())
            .setParameter(10, batch.getGeneration());
    Object row =
        NativeQueries.prepareReturning(ctx.em(), query, "scheduler_batch").getSingleResult();
    return row instanceof Object[] values ? statements.mapBatchRow(values) : batch;
  }

  @Override
  public Optional<BatchEntity> findBatchById(UUID batchId) {
    // Native read: EclipseLink 4 maps a null native uuid column (partition_set_id) with a
    // NullPointerException, so this store does not load BatchEntity through JPA.
    return findBatchesByIds(List.of(batchId)).stream().findFirst();
  }

  @Override
  public List<BatchEntity> findBatchesByIds(List<UUID> batchIds) {
    return statements.findBatchesByIds(batchIds);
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
    // language=PostgreSQL
    String sql =
        String.format(
            """
            UPDATE scheduler_batch SET %1$s = %1$s + 1
            WHERE batch_id = ?
            RETURNING completed_items, failed_items, total_items, progress_hook
            """,
            counter.columnName());
    try {
      Query query = NativeQueries.create(ctx.em(), sql).setParameter(1, batchId);
      Object result =
          NativeQueries.prepareReturning(ctx.em(), query, "scheduler_batch").getSingleResult();
      return mapIncrementResult(batchId, result, this::parseProgressHook);
    } catch (NoResultException e) {
      throw new IllegalStateException("Batch not found: " + batchId, e);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("increment batch " + counter.operationName(), e);
    }
  }

  static BatchProgress mapIncrementResult(
      UUID batchId, Object result, Function<Object, JobPayload> progressHookParser) {
    return SqlBatchStatements.mapCounterResult(batchId, result, progressHookParser);
  }

  @Override
  public boolean markBatchCompleteIfReady(UUID batchId) {
    return statements.markBatchCompleteIfReady(batchId);
  }

  @Override
  public List<UUID> findRecoverableBatchIds(int limit) {
    return statements.findRecoverableBatchIds(limit);
  }

  @Override
  public boolean updateBatchTotalItems(UUID batchId, int totalItems) {
    return statements.updateBatchTotalItems(batchId, totalItems);
  }

  @Override
  public BatchMetricsEntity saveBatchMetrics(BatchMetricsEntity metrics) {
    // language=PostgreSQL
    String sql =
        """
        INSERT INTO scheduler_batch_metrics
          (batch_id, total_duration_ms, child_execution_ms, overhead_ms, child_count,
           success_count, failure_count, started_at, completed_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (batch_id) DO UPDATE SET
          total_duration_ms = EXCLUDED.total_duration_ms,
          child_execution_ms = EXCLUDED.child_execution_ms,
          overhead_ms = EXCLUDED.overhead_ms,
          child_count = EXCLUDED.child_count,
          success_count = EXCLUDED.success_count,
          failure_count = EXCLUDED.failure_count,
          started_at = EXCLUDED.started_at,
          completed_at = EXCLUDED.completed_at,
          version = scheduler_batch_metrics.version + 1
        """;
    return statements.saveNativeBatchMetrics(sql, metrics);
  }

  @Override
  public Optional<BatchMetricsEntity> findBatchMetrics(UUID batchId) {
    return statements.findBatchMetrics(batchId);
  }

  @Override
  public void addChildExecutionTime(UUID batchId, long durationMs) {
    statements.addChildExecutionTime(batchId, durationMs);
  }

  @Override
  public void finalizeBatchMetrics(UUID batchId) {
    // language=PostgreSQL
    String sql =
        """
        UPDATE scheduler_batch_metrics
        SET completed_at = statement_timestamp(),
            total_duration_ms = CASE WHEN started_at IS NOT NULL
              THEN ROUND(EXTRACT(EPOCH FROM (statement_timestamp() - started_at)) * 1000)::bigint
              ELSE NULL END,
            overhead_ms = CASE WHEN started_at IS NOT NULL AND child_execution_ms IS NOT NULL
              THEN ROUND(EXTRACT(EPOCH FROM (statement_timestamp() - started_at)) * 1000)::bigint
                   - child_execution_ms
              ELSE NULL END
        WHERE batch_id = ? AND completed_at IS NULL
        """;
    statements.finalizeBatchMetrics(sql, batchId);
  }

  @Override
  public void updateBatchMetricsChildCount(UUID batchId, int childCount) {
    statements.updateBatchMetricsChildCount(batchId, childCount);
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

  private String progressHookJson(JobPayload progressHook) {
    return JOB_PAYLOAD_CONVERTER.convertToDatabaseColumn(progressHook);
  }
}
