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

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.sql.SqlSignalOperations;

/** Native Signal statements and value conversions for MySQL. */
final class MysqlSignalOperations implements SqlSignalOperations.Dialect {

  static SignalStore create(MysqlStoreContext ctx) {
    return new SqlSignalOperations(
        ctx,
        new MysqlSignalOperations(),
        MysqlJobRowMapper.HYDRATION_SELECT,
        MysqlJobRowMapper::hydrateRows);
  }

  @Override
  public Query prepareTimeoutScan(EntityManager em, Instant now, int limit) {
    String sql = SqlSignalOperations.TIMEOUT_SCAN_SQL + "LIMIT " + limit;
    return NativeQueries.create(em, sql).setParameter(1, Timestamp.from(now));
  }

  @Override
  public String deliverByIdSql() {
    return deliverySql("job_id = ?");
  }

  @Override
  public String deliverByKeySql() {
    // utf8mb4_bin ignores trailing spaces in equality. Keep the indexed predicate and check length.
    return deliverySql("signal_key = ? AND CHAR_LENGTH(signal_key) = ?");
  }

  @Override
  public Query bindDeliveryKey(Query query, int position, String signalKey) {
    return query
        .setParameter(position, signalKey)
        .setParameter(position + 1, signalKey.codePointCount(0, signalKey.length()));
  }

  private static String deliverySql(String selectorPredicate) {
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
        updated_at = NOW(3), version = version + 1
    """
        + "WHERE "
        + selectorPredicate
        + " AND status = 'WAITING'";
  }

  @Override
  public Object jobIdParameter(UUID jobId) {
    return UuidByteArrayConverter.toBytes(jobId);
  }

  @Override
  public UUID timeoutRowId(Object value) {
    return UuidByteArrayConverter.fromBytes((byte[]) value);
  }
}
