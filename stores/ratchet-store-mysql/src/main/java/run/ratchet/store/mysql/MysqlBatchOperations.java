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

import jakarta.persistence.NoResultException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.jboss.logging.Logger;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.BatchProgress;
import run.ratchet.store.dto.ChildResult;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.sql.SqlBatchStatements;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.util.BatchProgressRows;

final class MysqlBatchOperations implements BatchStore {

  private static final Logger log = Logger.getLogger(MysqlBatchOperations.class);
  private static final JobPayloadConverter JOB_PAYLOAD_CONVERTER = new JobPayloadConverter();

  private final MysqlStoreContext ctx;
  private final SqlBatchStatements statements;

  MysqlBatchOperations(MysqlStoreContext ctx) {
    this.ctx = ctx;
    this.statements = new SqlBatchStatements(ctx, SqlDialectCodec.MYSQL, this::parseProgressHook);
  }

  @Override
  public List<ChildResult> findSucceededChildResults(UUID batchId, UUID afterJobId, int limit) {
    return statements.findSucceededChildResults(batchId, afterJobId, limit);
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

  // Non-locking discovery uses the caller's snapshot, checked for parent visibility first.
  // Do not filter queue status here: queue rows may postdate that snapshot. CHILD_LOCK_SQL
  // rechecks status under lock. The index hint prevents index merge plans.
  static final String CHILD_DISCOVERY_FIRST_SQL =
      """
      SELECT c.job_id
      FROM scheduler_job c FORCE INDEX (idx_job_depends_on)
      WHERE c.depends_on = ? AND c.job_type = 'BATCH_CHILD'
      ORDER BY c.job_id
      LIMIT 500
      """;

  static final String CHILD_DISCOVERY_SQL =
      """
      SELECT c.job_id
      FROM scheduler_job c FORCE INDEX (idx_job_depends_on)
      WHERE c.depends_on = ? AND c.job_type = 'BATCH_CHILD' AND c.job_id > ?
      ORDER BY c.job_id
      LIMIT 500
      """;

  static final String CHILD_LOCK_SQL =
      """
      SELECT job_id FROM scheduler_job_queue FORCE INDEX (PRIMARY)
      WHERE job_id IN (%s) AND status IN (%s)
      ORDER BY job_id
      FOR UPDATE
      """;

  private int changeBatchChildren(UUID batchId, String operation) {
    if (!operation.equals("cancel")) {
      // Hold the parent lock through the entire sweep, including repeated repair calls.
      List<?> parents =
          NativeQueries.create(
                  ctx.em(),
                  """
                  SELECT status FROM scheduler_job_queue WHERE job_id = ? FOR UPDATE
                  """)
              .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
              .getResultList();
      String expected = operation.equals("pause") ? "PAUSED" : "PENDING";
      if (parents.isEmpty() || !expected.equals(parents.get(0))) {
        return 0;
      }
    }
    // A batch's children commit in the parent's transaction, so a snapshot that sees the parent
    // job row sees every child. A cancel locks no parent, so only a miss takes a shared lock to
    // tell an old snapshot from a missing batch.
    boolean visible =
        !NativeQueries.create(ctx.em(), "SELECT 1 FROM scheduler_job WHERE job_id = ?")
            .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
            .getResultList()
            .isEmpty();
    if (!visible) {
      boolean exists =
          !operation.equals("cancel")
              || !NativeQueries.create(
                      ctx.em(),
                      "SELECT job_id FROM scheduler_job WHERE job_id = ? LOCK IN SHARE MODE")
                  .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
                  .getResultList()
                  .isEmpty();
      if (exists) {
        throw new RatchetTransientStoreException(
            "Transaction's snapshot predates batch " + batchId + "; retry in a new transaction");
      }
    }
    String statuses =
        switch (operation) {
          case "cancel" -> "'PENDING', 'PAUSED', 'WAITING'";
          case "pause" -> "'PENDING'";
          default -> "'PAUSED'";
        };
    // Cursor pages repeat from the first child until a pass changes nothing, catching children
    // returned to a matching status behind the cursor. Cancel is terminal. For pause/resume,
    // a RUNNING child may fail and retry to PENDING, but each candidate changes once: the reverse
    // operation and batch retry need the parent lock held here.
    // Re-passes also cover READ COMMITTED, where InnoDB releases nonmatching row locks.
    int total = 0;
    byte[] cursor = null;
    int passStart = 0;
    // Lock the parent first, then child queue rows by ascending primary key, never a status
    // index. REPEATABLE READ also retains locks on children whose status does not match;
    // that only blocks, without a cycle, because claims also lock queue rows by primary key.
    while (true) {
      var discovery =
          NativeQueries.create(
                  ctx.em(), cursor == null ? CHILD_DISCOVERY_FIRST_SQL : CHILD_DISCOVERY_SQL)
              .setParameter(1, UuidByteArrayConverter.toBytes(batchId));
      if (cursor != null) discovery.setParameter(2, cursor);
      List<?> discovered = discovery.getResultList();
      if (discovered.isEmpty()) {
        if (total == passStart) break;
        passStart = total;
        cursor = null;
        continue;
      }
      cursor = (byte[]) discovered.get(discovered.size() - 1);
      String candidates = String.join(", ", Collections.nCopies(discovered.size(), "?"));
      var selection =
          NativeQueries.create(ctx.em(), CHILD_LOCK_SQL.formatted(candidates, statuses));
      for (int i = 0; i < discovered.size(); i++) {
        selection.setParameter(i + 1, discovered.get(i));
      }
      List<?> ids = selection.getResultList();
      if (ids.isEmpty()) {
        continue;
      }
      String placeholders = String.join(", ", Collections.nCopies(ids.size(), "?"));
      String sql;
      if (operation.equals("cancel")) {
        sql =
            """
            UPDATE scheduler_job SET row_version = row_version + 1, terminal_status = 'CANCELED', canceled_claim_seq = NULL, terminated_at = NOW(3)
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
            UPDATE scheduler_job_queue FORCE INDEX (PRIMARY) SET %s, updated_at = NOW(3)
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
          .setParameter(2, UuidByteArrayConverter.toBytes(batchId))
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
    try {
      // language=MySQL
      String sql =
          """
          INSERT INTO scheduler_batch
            (batch_id, total_items, completed_items, failed_items,
             completion_processed, progress_hook, reducer, fold_claimed_at, partition_set_id, generation)
          VALUES (?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), ?, ?, ?)
          ON DUPLICATE KEY UPDATE
            total_items = VALUES(total_items),
            completed_items = VALUES(completed_items),
            failed_items = VALUES(failed_items),
            completion_processed = VALUES(completion_processed),
            progress_hook = VALUES(progress_hook),
            reducer = VALUES(reducer),
            fold_claimed_at = VALUES(fold_claimed_at),
            partition_set_id = VALUES(partition_set_id),
            generation = VALUES(generation),
            version = version + 1
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, UuidByteArrayConverter.toBytes(batch.getId()))
          .setParameter(2, batch.getTotalItems())
          .setParameter(3, batch.getCompletedItems())
          .setParameter(4, batch.getFailedItems())
          .setParameter(5, Boolean.TRUE.equals(batch.getCompletionProcessed()) ? 1 : 0)
          .setParameter(6, progressHookJson(batch.getProgressHook()))
          .setParameter(7, batch.getReducer())
          .setParameter(
              8, batch.getFoldClaimedAt() == null ? null : Timestamp.from(batch.getFoldClaimedAt()))
          .setParameter(
              9,
              batch.getPartitionSetId() == null
                  ? null
                  : UuidByteArrayConverter.toBytes(batch.getPartitionSetId()))
          .setParameter(10, batch.getGeneration())
          .executeUpdate();
      ctx.em().flush();
      return findBatchById(batch.getId()).orElse(batch);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("save batch", e);
    }
  }

  @Override
  public Optional<BatchEntity> findBatchById(UUID batchId) {
    BatchEntity batch = ctx.em().find(BatchEntity.class, batchId);
    refreshIfManaged(batch);
    return Optional.ofNullable(batch);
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
    try {
      // MySQL 8.0 does not support UPDATE ... RETURNING. Keep the row locked from the
      // snapshot read through the counter update so the returned BatchProgress reflects
      // the exact increment applied by this transaction.
      // language=MySQL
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
                  .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
                  .getSingleResult();

      int newValue = counter.nextValue(locked);
      // language=MySQL
      String updateSql =
          "UPDATE scheduler_batch SET " + counter.columnName + " = ? WHERE batch_id = ?";
      NativeQueries.create(ctx.em(), updateSql)
          .setParameter(1, newValue)
          .setParameter(2, UuidByteArrayConverter.toBytes(batchId))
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
      return statements.markBatchCompleteIfReady(batchId);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("mark batch complete", e);
    }
  }

  @Override
  public List<UUID> findRecoverableBatchIds(int limit) {
    try {
      return statements.findRecoverableBatchIds(limit);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find recoverable batch ids", e);
    }
  }

  @Override
  public boolean updateBatchTotalItems(UUID batchId, int totalItems) {
    try {
      return statements.updateBatchTotalItems(batchId, totalItems);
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
    return statements.findBatchMetrics(batchId);
  }

  @Override
  public void addChildExecutionTime(UUID batchId, long durationMs) {
    try {
      statements.addChildExecutionTime(batchId, durationMs);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("add child execution time", e);
    }
  }

  @Override
  public void finalizeBatchMetrics(UUID batchId) {
    try {
      // language=MySQL
      String sql =
          """
          UPDATE scheduler_batch_metrics
          SET completed_at = NOW(3),
              total_duration_ms = TIMESTAMPDIFF(MICROSECOND, started_at, NOW(3)) / 1000,
              overhead_ms = COALESCE(
                TIMESTAMPDIFF(MICROSECOND, started_at, NOW(3)) / 1000 - child_execution_ms, 0)
          WHERE batch_id = ? AND completed_at IS NULL
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, UuidByteArrayConverter.toBytes(batchId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("finalize batch metrics", e);
    }
  }

  @Override
  public void updateBatchMetricsChildCount(UUID batchId, int childCount) {
    try {
      statements.updateBatchMetricsChildCount(batchId, childCount);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("update batch metrics child count", e);
    }
  }

  private void refreshIfManaged(BatchEntity batch) {
    if (batch != null && ctx.em().contains(batch)) {
      ctx.em().refresh(batch);
    }
  }

  private String progressHookJson(JobPayload progressHook) {
    return JOB_PAYLOAD_CONVERTER.convertToDatabaseColumn(progressHook);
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
