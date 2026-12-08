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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.sql.SqlBusinessKeyReservations;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.util.BusinessKeyReservations;

final class OracleBusinessKeyReservations extends SqlBusinessKeyReservations {

  static final int DELETE_RESERVATIONS_CHUNK_SIZE = OWNER_PAGE_SIZE;

  static final String OWNER_TABLE_QUEUE = BusinessKeyReservations.OWNER_TABLE_QUEUE;
  static final String OWNER_TABLE_RECURRING = BusinessKeyReservations.OWNER_TABLE_RECURRING;

  // language=Oracle
  static final String BKRES_INSERT_SQL =
      """
      INSERT INTO scheduler_business_key_reservation
        (business_key, owner_job_id, owner_table, reserved_at)
      VALUES (?, ?, ?, ?)
      """;

  OracleBusinessKeyReservations(OracleStoreContext ctx) {
    super(ctx, SqlDialectCodec.ORACLE, OracleJobRowMapper::uuidOrNull, ExpiryPaging.OFFSET_FETCH);
  }

  @Override
  public boolean tryReserve(String businessKey, UUID ownerJobId, String ownerTable) {
    // This hint applies only to single-table INSERT, names the unique key, and disables
    // APPEND and parallel DML.
    String sql =
        """
        INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_business_key_reservation
          (business_key)) */ INTO scheduler_business_key_reservation
          (business_key, owner_job_id, owner_table, reserved_at)
        VALUES (?, ?, ?, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP))
        """;
    return NativeQueries.create(ctx.em(), sql)
            .setParameter(1, businessKey)
            .setParameter(2, UuidRawConverter.toBytes(ownerJobId))
            .setParameter(3, ownerTable)
            .executeUpdate()
        == 1;
  }

  void insertReservation(String businessKey, UUID ownerJobId, String ownerTable) {
    Objects.requireNonNull(businessKey, "businessKey");
    // Keep DML local: Oracle stores UUIDs as binary values and uses dialect-specific timestamps.
    // language=Oracle
    String sql =
        """
        INSERT INTO scheduler_business_key_reservation
          (business_key, owner_job_id, owner_table, reserved_at)
        VALUES (?, ?, ?, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP))
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, businessKey)
        .setParameter(2, UuidRawConverter.toBytes(ownerJobId))
        .setParameter(3, ownerTable)
        .executeUpdate();
  }

  void bindInsert(Query q, JobEntity job, Timestamp nowTs) {
    bindInsert(q, job, nowTs, 1);
  }

  int bindInsert(Query q, JobEntity job, Timestamp nowTs, int i) {
    q.setParameter(i++, Objects.requireNonNull(job.getBusinessKey(), "businessKey"));
    q.setParameter(i++, UuidRawConverter.toBytes(job.getId()));
    q.setParameter(i++, BusinessKeyReservations.ownerTableFor(job.getJobType()));
    q.setParameter(i, nowTs);
    return i + 1;
  }

  @Override
  protected HoldExpiry holdExpiry(Instant now) {
    return HoldExpiry.strictlyBefore(now);
  }
}
