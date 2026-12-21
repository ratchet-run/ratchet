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

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.sql.SqlDialectCodec.ExactText;
import run.ratchet.store.util.RowValues;

/** Runs the common signal transitions using the installed dialect's native statements. */
public final class SqlSignalOperations implements SignalStore {
  public interface Dialect {
    Query prepareTimeoutScan(EntityManager em, String sql, Instant now, int limit);

    String deliverByIdSql();

    String deliverByKeySql(ExactText key);

    SqlDialectCodec codec();

    UUID timeoutRowId(Object value);
  }

  // language=SQL
  private static final String TIMEOUT_SCAN_SQL =
      """
      SELECT q.job_id, q.signal_key, q.signal_timeout, q.version
      FROM scheduler_job_queue q
      WHERE q.status = 'WAITING'
        AND q.signal_timeout IS NOT NULL
        AND q.signal_timeout <= ?
      """;

  private final AbstractSqlStoreContext ctx;
  private final Dialect dialect;
  private final String hydrationSelect;
  private final Function<List<Object[]>, List<JobEntity>> hydrateRows;
  private final Logger log;

  public SqlSignalOperations(
      AbstractSqlStoreContext ctx,
      Dialect dialect,
      String projection,
      Function<List<Object[]>, List<JobEntity>> hydrateRows) {
    this.ctx = ctx;
    this.dialect = dialect;
    this.hydrationSelect =
        "SELECT "
            + projection
            + " FROM scheduler_job c LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id"
            + " WHERE q.signal_delivery_id = ?";
    this.hydrateRows = hydrateRows;
    this.log = Logger.getLogger(dialect.getClass());
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<ExpiredSignalWait> findTimedOutSignalJobs(
      Instant now, int limit, @Nullable ExpiredSignalWait after) {
    if (limit <= 0) {
      throw new IllegalArgumentException("limit must be positive: " + limit);
    }
    try {
      String sql = TIMEOUT_SCAN_SQL;
      if (after != null) {
        // The first comparison starts the index range at the last deadline.
        sql += "AND q.signal_timeout >= ? AND (q.signal_timeout > ? OR q.job_id > ?)\n";
      }
      sql += "ORDER BY q.signal_timeout ASC, q.job_id ASC\n";
      Query query = dialect.prepareTimeoutScan(ctx.em(), sql, now, limit);
      if (after != null) {
        Timestamp timeout = Timestamp.from(after.timeout());
        query.setParameter(2, timeout);
        query.setParameter(3, timeout);
        query.setParameter(4, dialect.codec().uuid(after.jobId()));
      }
      List<Object[]> rows = query.getResultList();
      List<ExpiredSignalWait> result = new ArrayList<>(rows.size());
      for (Object[] row : rows) {
        result.add(
            new ExpiredSignalWait(
                dialect.timeoutRowId(row[0]),
                (String) row[1],
                RowValues.instantOrNull(row[2]),
                ((Number) row[3]).intValue()));
      }
      return result;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find timed out signal jobs", e);
    }
  }

  @Override
  public int deliverSignalById(
      UUID jobId,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    try {
      Query query =
          deliveryQuery(
              dialect.deliverByIdSql(),
              payload,
              payloadType,
              outcome,
              rejectionReason,
              deliveredBy,
              deliveredAt,
              deliveryId);
      int updated = query.setParameter(8, dialect.codec().uuid(jobId)).executeUpdate();
      log.debugf("deliverSignalById(%s): %s row(s) updated", jobId, updated);
      return updated;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("deliver signal by id", e);
    }
  }

  @Override
  public int deliverSignalByKey(
      String signalKey,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    if (signalKey == null || signalKey.isBlank()) {
      throw new IllegalArgumentException("signal key must not be null or blank");
    }
    try {
      var key = dialect.codec().exactSignalKey(signalKey);
      Query query =
          deliveryQuery(
              dialect.deliverByKeySql(key),
              payload,
              payloadType,
              outcome,
              rejectionReason,
              deliveredBy,
              deliveredAt,
              deliveryId);
      key.bind(query, 8);
      int updated = query.executeUpdate();
      log.debugf("deliverSignalByKey('%s'): %s row(s) updated", signalKey, updated);
      return updated;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("deliver signal by key", e);
    }
  }

  private Query deliveryQuery(
      String sql,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId) {
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, payload)
        .setParameter(2, payloadType)
        .setParameter(3, outcome)
        .setParameter(4, rejectionReason)
        .setParameter(5, deliveredAt != null ? Timestamp.from(deliveredAt) : null)
        .setParameter(6, deliveredBy)
        .setParameter(7, deliveryId);
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<JobEntity> findJobsBySignalDeliveryId(String deliveryId) {
    if (deliveryId == null || deliveryId.isBlank()) {
      return List.of();
    }
    try {
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), hydrationSelect)
              .setParameter(1, deliveryId)
              .getResultList();
      return hydrateRows.apply(rows);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find jobs by signal delivery id", e);
    }
  }
}
