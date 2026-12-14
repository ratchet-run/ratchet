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

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.time.Instant;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlDialectCodec.ExactText;
import run.ratchet.store.sql.SqlSignalOperations;
import run.ratchet.store.util.RowValues;

/** Native Signal statements and value conversions for Oracle. */
final class OracleSignalOperations implements SqlSignalOperations.Dialect {

  static SignalStore create(OracleStoreContext ctx) {
    return new SqlSignalOperations(
        ctx,
        new OracleSignalOperations(),
        OracleJobRowMapper.HYDRATION_SELECT,
        OracleJobRowMapper::hydrateRows);
  }

  @Override
  public Query prepareTimeoutScan(EntityManager em, Instant now, int limit) {
    String sql = SqlSignalOperations.TIMEOUT_SCAN_SQL + "FETCH FIRST " + limit + " ROWS ONLY";
    return NativeQueries.create(em, sql).setParameter(1, OracleTimestamps.microTimestamp(now));
  }

  @Override
  public String deliverByIdSql() {
    return deliverySql("job_id = ?");
  }

  @Override
  public String deliverByKeySql(ExactText key) {
    return deliverySql(key.sql());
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
        updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), version = version + 1
    """
        + "WHERE "
        + selectorPredicate
        + " AND status = 'WAITING'";
  }

  @Override
  public SqlDialectCodec codec() {
    return SqlDialectCodec.ORACLE;
  }

  @Override
  public UUID timeoutRowId(Object value) {
    return UuidRawConverter.fromBytes((byte[]) value);
  }

  @Override
  public String timeoutRowText(Object value) {
    return RowValues.stringOrNull(value);
  }
}
