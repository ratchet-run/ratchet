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

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.sql.SqlSignalOperations;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.store.util.RowValues;

/** Native Signal statements and value conversions for SQL Server. */
final class SqlserverSignalOperations implements SqlSignalOperations.Dialect {

  static SignalStore create(SqlserverStoreContext ctx) {
    return new SqlSignalOperations(
        ctx,
        new SqlserverSignalOperations(),
        SqlserverJobRowMapper.hydrationSelect(),
        SqlserverJobRowMapper::hydrateRows);
  }

  @Override
  public Query prepareTimeoutScan(EntityManager em, Instant now, int limit) {
    return NativeQueries.create(em, SqlSignalOperations.TIMEOUT_SCAN_SQL)
        .setParameter(1, Timestamp.from(now))
        .setMaxResults(limit);
  }

  @Override
  public String deliverByIdSql() {
    return """
    UPDATE scheduler_job_queue
    SET status = 'PENDING',
        signal_payload = ?,
        signal_payload_type = ?,
        signal_outcome = ?,
        signal_rejection_reason = ?,
        signal_delivered_at = ?,
        signal_delivered_by = ?,
        signal_delivery_id = ?,
        updated_at = SYSUTCDATETIME(), version = version + 1
    WHERE job_id = ? AND status = 'WAITING'
    """;
  }

  @Override
  public String deliverByKeySql() {
    // A scan can wait on row locks held by unrelated jobs. Keep the indexed seek.
    // BIN2 equality ignores trailing spaces, so also check the stored length.
    return """
    UPDATE q
    SET status = 'PENDING',
        signal_payload = ?,
        signal_payload_type = ?,
        signal_outcome = ?,
        signal_rejection_reason = ?,
        signal_delivered_at = ?,
        signal_delivered_by = ?,
        signal_delivery_id = ?,
        updated_at = SYSUTCDATETIME(), version = q.version + 1
    FROM scheduler_job_queue q WITH (FORCESEEK, INDEX(idx_signal_key_status))
    WHERE q.signal_key = ? AND DATALENGTH(q.signal_key) = ? AND q.status = 'WAITING'
    """;
  }

  @Override
  public Query bindDeliveryKey(Query query, int position, String signalKey) {
    return query
        .setParameter(position, signalKey)
        .setParameter(position + 1, signalKey.length() * Character.BYTES);
  }

  @Override
  public Object jobIdParameter(UUID jobId) {
    return UuidByteArrayConverter.toBytes(jobId);
  }

  @Override
  public UUID timeoutRowId(Object value) {
    return RowValues.uuidOrNull(value);
  }
}
