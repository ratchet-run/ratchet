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

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlDialectCodec.ExactText;
import run.ratchet.store.sql.SqlSignalOperations;

/** Native Signal statements and value conversions for PostgreSQL. */
final class PostgresqlSignalOperations implements SqlSignalOperations.Dialect {

  static SignalStore create(PostgresqlStoreContext ctx) {
    return new SqlSignalOperations(
        ctx,
        new PostgresqlSignalOperations(),
        PostgresqlJobRowMapper.hydrationSelect(),
        PostgresqlJobRowMapper::hydrateRows);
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
        updated_at = NOW(), version = version + 1
    WHERE job_id = ? AND status = 'WAITING'
    """;
  }

  @Override
  public String deliverByKeySql(ExactText key) {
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
        updated_at = NOW(), version = version + 1
    WHERE %s AND status = 'WAITING'
    """
        .formatted(key.sql());
  }

  @Override
  public SqlDialectCodec codec() {
    return SqlDialectCodec.POSTGRESQL;
  }

  @Override
  public UUID timeoutRowId(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof UUID uuid) {
      return uuid;
    }
    return UUID.fromString(value.toString());
  }
}
