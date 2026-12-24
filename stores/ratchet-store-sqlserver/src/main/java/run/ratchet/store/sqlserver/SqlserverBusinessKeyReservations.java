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

import jakarta.persistence.Query;
import java.util.List;
import java.util.UUID;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlBusinessKeyReservations;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.store.util.BusinessKeyReservations;
import run.ratchet.store.util.StatusClassifier;

final class SqlserverBusinessKeyReservations extends SqlBusinessKeyReservations {

  static final String OWNER_TABLE_QUEUE = BusinessKeyReservations.OWNER_TABLE_QUEUE;
  static final String OWNER_TABLE_RECURRING = BusinessKeyReservations.OWNER_TABLE_RECURRING;

  static final int DELETE_RESERVATIONS_CHUNK_SIZE = OWNER_PAGE_SIZE;

  // Force the primary-key seek so a hold delete does not lock other holds in expiry order.
  // language=SQL Server
  private static final String DELETE_HOLD_BY_KEY =
      """
      DELETE r FROM scheduler_business_key_reservation r
          WITH (FORCESEEK, INDEX(pk_scheduler_business_key_reservation))
      WHERE r.business_key = ? AND r.held_until IS NOT NULL
      """;

  SqlserverBusinessKeyReservations(SqlserverStoreContext ctx) {
    super(
        ctx,
        SqlDialectCodec.SQLSERVER,
        SqlserverJobRowMapper::uuidOrNull,
        ExpiryPaging.OFFSET_FETCH);
  }

  static String ownerTableFor(JobExecutionType jobType) {
    return BusinessKeyReservations.ownerTableFor(jobType);
  }

  static String ownerTableFor(String jobType) {
    return BusinessKeyReservations.ownerTableFor(jobType);
  }

  @Override
  public boolean tryReserve(String businessKey, UUID ownerJobId, String ownerTable) {
    try {
      // Guarded INSERT with UPDLOCK/HOLDLOCK or MERGE WITH (HOLDLOCK) takes key-range locks
      // that block unrelated new keys in the same index gap until commit (measured). This batch
      // touches only one key. NOCOUNT and XACT_ABORT are scoped to sp_executesql/sp_prepexec:
      // a session with XACT_ABORT ON retains it, and a caught duplicate leaves the transaction
      // usable (measured).
      String sql =
          """
          SET NOCOUNT ON;
          SET XACT_ABORT OFF;
          BEGIN TRY
            INSERT INTO scheduler_business_key_reservation
              (business_key, owner_job_id, owner_table, reserved_at)
            VALUES (?, ?, ?, SYSUTCDATETIME());
            SELECT 1;
          END TRY
          BEGIN CATCH
            IF ERROR_NUMBER() IN (2601, 2627) AND XACT_STATE() <> -1 SELECT 0;
            ELSE THROW;
          END CATCH
          """;
      Number inserted =
          (Number)
              NativeQueries.create(ctx.em(), sql)
                  .setParameter(1, businessKey)
                  .setParameter(2, UuidByteArrayConverter.toBytes(ownerJobId))
                  .setParameter(3, ownerTable)
                  .getSingleResult();
      return inserted.intValue() == 1;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("try reserve business key", e);
    }
  }

  void insertReservation(String businessKey, UUID ownerJobId, String ownerTable) {
    try {
      // Keep DML local: SQL Server owns its timestamp expression. UUID columns are BINARY(16), so
      // bind ids as canonical bytes via UuidByteArrayConverter.toBytes.
      // language=SQL Server
      String sql =
          """
          INSERT INTO scheduler_business_key_reservation
            (business_key, owner_job_id, owner_table, reserved_at)
          VALUES (?, ?, ?, SYSUTCDATETIME())
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, businessKey)
          .setParameter(2, UuidByteArrayConverter.toBytes(ownerJobId))
          .setParameter(3, ownerTable)
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("insert business key reservation", e);
    }
  }

  int bindInsert(Query q, JobEntity job, int i) {
    q.setParameter(i++, job.getBusinessKey());
    q.setParameter(i++, UuidByteArrayConverter.toBytes(job.getId()));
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

  void syncForJob(JobEntity job) {
    try {
      deleteReservationByOwner(job.getId(), ownerTableFor(job.getJobType()));
      JobStatus status = StatusClassifier.effectiveStatus(job.getStatus());
      if (StatusClassifier.isLiveStatus(status) && job.getBusinessKey() != null) {
        insertReservation(job.getBusinessKey(), job.getId(), ownerTableFor(job.getJobType()));
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("sync business key reservation", e);
    }
  }

  /**
   * Rebuilds the active reservation for one job.
   *
   * @implNote TX: REQUIRED - callers must invoke this inside the same store transaction that
   *     changed the job state. The delete/read/insert sequence must commit or roll back as one
   *     unit.
   */
  void syncForJob(UUID ownerJobId, JobStatus status) {
    try {
      deleteReservationByOwner(ownerJobId, OWNER_TABLE_QUEUE);
      if (!StatusClassifier.isLiveStatus(status)) {
        return;
      }
      // language=SQL Server
      String selectSql = "SELECT business_key, job_type FROM scheduler_job WHERE job_id = ?";
      @SuppressWarnings("unchecked")
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), selectSql)
              .setParameter(1, UuidByteArrayConverter.toBytes(ownerJobId))
              .getResultList();
      if (rows.isEmpty()) {
        return;
      }
      Object[] row = rows.get(0);
      String businessKey = (String) row[0];
      if (businessKey != null) {
        insertReservation(businessKey, ownerJobId, ownerTableFor((String) row[1]));
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("sync business key reservation", e);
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

  @Override
  protected String lockHoldsSql(String placeholders, String predicate) {
    return """
    SELECT r.business_key, r.owner_job_id, r.held_claim_seq FROM scheduler_business_key_reservation r
        WITH (UPDLOCK, ROWLOCK, READPAST, FORCESEEK,
              INDEX(pk_scheduler_business_key_reservation))
    WHERE r.business_key IN (%s) AND %s
    """
        .formatted(placeholders, predicate);
  }

  // Seek the owner index to avoid waiting on unrelated reservation deletes.
  @Override
  protected String deleteOwnersSql(String placeholders) {
    return """
    DELETE r
    FROM scheduler_business_key_reservation r WITH (ROWLOCK, FORCESEEK, INDEX(idx_bk_owner))
    WHERE r.owner_job_id IN (%s) AND r.owner_table = ?
    """
        .formatted(placeholders);
  }

  @Override
  protected String deleteSingleHoldSql() {
    return DELETE_HOLD_BY_KEY
        + " AND r.owner_job_id = ? AND r.owner_table = 'QUEUE' AND r.held_claim_seq = ?";
  }

  @Override
  protected String deleteHoldSql(String predicate) {
    return deleteSingleHoldSql() + " AND " + predicate;
  }

  @Override
  protected String expiryDeleteSql(HoldExpiry expiry) {
    return deleteHoldSql("r." + expiry.comparison());
  }

  @Override
  protected String expiryLockPredicate(HoldExpiry expiry) {
    return "r.owner_table = 'QUEUE' AND r.held_until IS NOT NULL AND r." + expiry.comparison();
  }
}
