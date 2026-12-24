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

import jakarta.persistence.Query;
import java.util.List;
import java.util.UUID;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlBusinessKeyReservations;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.util.BusinessKeyReservations;

final class PostgresqlBusinessKeyReservations extends SqlBusinessKeyReservations {

  static final String OWNER_TABLE_QUEUE = BusinessKeyReservations.OWNER_TABLE_QUEUE;
  static final String OWNER_TABLE_RECURRING = BusinessKeyReservations.OWNER_TABLE_RECURRING;

  static final int DELETE_RESERVATIONS_CHUNK_SIZE = OWNER_PAGE_SIZE;

  PostgresqlBusinessKeyReservations(PostgresqlStoreContext ctx) {
    super(
        ctx,
        SqlDialectCodec.POSTGRESQL,
        PostgresqlJobRowMapper::uuidOrNull,
        ExpiryPaging.LIMIT_OFFSET);
  }

  static String ownerTableFor(JobExecutionType jobType) {
    return BusinessKeyReservations.ownerTableFor(jobType);
  }

  @Override
  public boolean tryReserve(String businessKey, UUID ownerJobId, String ownerTable) {
    try {
      String sql =
          """
          INSERT INTO scheduler_business_key_reservation
            (business_key, owner_job_id, owner_table, reserved_at)
          VALUES (?, ?, ?, statement_timestamp())
          ON CONFLICT (business_key) DO NOTHING
          """;
      return NativeQueries.create(ctx.em(), sql)
              .setParameter(1, businessKey)
              .setParameter(2, ownerJobId)
              .setParameter(3, ownerTable)
              .executeUpdate()
          == 1;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("try reserve business key", e);
    }
  }

  void insertReservation(String businessKey, UUID ownerJobId, String ownerTable) {
    try {
      // Keep DML local: PostgreSQL binds UUID values directly and owns its timestamp expression.
      // language=PostgreSQL
      String sql =
          """
          INSERT INTO scheduler_business_key_reservation
            (business_key, owner_job_id, owner_table, reserved_at)
          VALUES (?, ?, ?, statement_timestamp())
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, businessKey)
          .setParameter(2, ownerJobId)
          .setParameter(3, ownerTable)
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("insert business key reservation", e);
    }
  }

  int bindInsert(Query q, JobEntity job, int i) {
    q.setParameter(i++, job.getBusinessKey());
    q.setParameter(i++, job.getId());
    q.setParameter(i++, ownerTableFor(job.getJobType()));
    return i;
  }

  @Override
  public int deleteReservationByOwner(UUID ownerJobId, String ownerTable) {
    try {
      return super.deleteReservationByOwner(ownerJobId, ownerTable);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete business key reservation", e);
    }
  }

  @Override
  protected void deleteReservationsByOwnersChunk(List<UUID> ownerJobIds, String ownerTable) {
    try {
      super.deleteReservationsByOwnersChunk(ownerJobIds, ownerTable);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete business key reservations", e);
    }
  }
}
