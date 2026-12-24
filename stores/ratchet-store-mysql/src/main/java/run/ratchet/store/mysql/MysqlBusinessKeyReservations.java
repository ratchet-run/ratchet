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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.api.KeyRule;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.sql.SqlBusinessKeyReservations;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.util.BusinessKeyReservations;

final class MysqlBusinessKeyReservations extends SqlBusinessKeyReservations {

  static final int DELETE_RESERVATIONS_CHUNK_SIZE = OWNER_PAGE_SIZE;

  static final String OWNER_TABLE_QUEUE = BusinessKeyReservations.OWNER_TABLE_QUEUE;
  static final String OWNER_TABLE_RECURRING = BusinessKeyReservations.OWNER_TABLE_RECURRING;

  // language=MySQL
  static final String BKRES_INSERT_SQL =
      """
      INSERT INTO scheduler_business_key_reservation
        (business_key, owner_job_id, owner_table, reserved_at)
      VALUES (?, ?, ?, ?)
      """;

  MysqlBusinessKeyReservations(MysqlStoreContext ctx) {
    super(ctx, SqlDialectCodec.MYSQL, MysqlJobRowMapper::uuidOrNull, ExpiryPaging.LIMIT_OFFSET);
  }

  @Override
  public boolean tryReserve(String businessKey, UUID ownerJobId, String ownerTable) {
    Objects.requireNonNull(businessKey, "businessKey");
    int maxLength = KeyRule.BUSINESS_KEY.maxLength();
    if (businessKey.length() > maxLength) {
      throw new IllegalArgumentException(
          "Business key must be at most " + maxLength + " characters");
    }
    // IGNORE is safe: truncation is prevented by the length check, the owner is a generated
    // UUID, and ownerTable is a constant; NULL and bad enum values cannot occur here.
    String sql =
        """
        INSERT IGNORE INTO scheduler_business_key_reservation
          (business_key, owner_job_id, owner_table, reserved_at)
        VALUES (?, ?, ?, NOW(3))
        """;
    return NativeQueries.create(ctx.em(), sql)
            .setParameter(1, businessKey)
            .setParameter(2, UuidByteArrayConverter.toBytes(ownerJobId))
            .setParameter(3, ownerTable)
            .executeUpdate()
        == 1;
  }

  void insertReservation(String businessKey, UUID ownerJobId, String ownerTable) {
    Objects.requireNonNull(businessKey, "businessKey");
    // Keep DML local: MySQL stores UUIDs as binary values and uses dialect-specific timestamps.
    // language=MySQL
    String sql =
        """
        INSERT INTO scheduler_business_key_reservation
          (business_key, owner_job_id, owner_table, reserved_at)
        VALUES (?, ?, ?, NOW(3))
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, businessKey)
        .setParameter(2, UuidByteArrayConverter.toBytes(ownerJobId))
        .setParameter(3, ownerTable)
        .executeUpdate();
  }

  void bindInsert(Query q, JobEntity job, Timestamp nowTs) {
    bindInsert(q, job, nowTs, 1);
  }

  int bindInsert(Query q, JobEntity job, Timestamp nowTs, int i) {
    q.setParameter(i++, Objects.requireNonNull(job.getBusinessKey(), "businessKey"));
    q.setParameter(i++, UuidByteArrayConverter.toBytes(job.getId()));
    q.setParameter(i++, BusinessKeyReservations.ownerTableFor(job.getJobType()));
    q.setParameter(i, nowTs);
    return i + 1;
  }

  @Override
  protected String holdReservationSql() {
    return """
    UPDATE scheduler_job j FORCE INDEX (PRIMARY)
    STRAIGHT_JOIN scheduler_business_key_reservation r FORCE INDEX (PRIMARY)
      ON r.business_key = j.business_key
    SET r.held_until = ?, r.held_by_node = ?, r.held_claim_seq = ?
    WHERE j.job_id = ? AND r.owner_job_id = ? AND r.owner_table = 'QUEUE'
    """;
  }

  // A locking read sees holds committed since the InnoDB REPEATABLE READ snapshot.
  @Override
  protected String heldOwnersSql(String placeholders) {
    return """
    SELECT owner_job_id FROM scheduler_business_key_reservation FORCE INDEX (idx_bk_owner)
    WHERE owner_job_id IN (%s) AND owner_table = 'QUEUE' AND held_until IS NOT NULL
    FOR UPDATE
    """
        .formatted(placeholders);
  }

  // Under REPEATABLE READ the primary-key seek avoids locking the expiry index range.
  @Override
  protected String lockHoldsSql(String placeholders, String predicate) {
    return """
    SELECT business_key, owner_job_id, held_claim_seq
    FROM scheduler_business_key_reservation FORCE INDEX (PRIMARY)
    WHERE business_key IN (%s) AND %s
    FOR UPDATE SKIP LOCKED
    """
        .formatted(placeholders, predicate);
  }

  // InnoDB lets an insert reuse a deleted row that purge has not removed yet. The insert locks
  // that row shared, then exclusive, and an exclusive request queued between the two deadlocks
  // with it. The first read locks the row exclusively but skips a busy row, so it never
  // queues. A locked row is read again under a shared lock, which waits for an exclusive holder
  // but not for the insert's shared lock. The release deletes only a row that is still its hold.
  private static final List<String> RELEASE_LOCK_SQL =
      List.of(releaseLockRead("FOR UPDATE SKIP LOCKED"), releaseLockRead("LOCK IN SHARE MODE"));

  private static String releaseLockRead(String lock) {
    return """
    SELECT 1 FROM scheduler_business_key_reservation FORCE INDEX (PRIMARY)
    WHERE business_key = ? AND owner_job_id = ? AND owner_table = 'QUEUE' AND held_claim_seq = ?
      AND held_until IS NOT NULL
    %s
    """
        .formatted(lock);
  }

  @Override
  protected List<String> releaseLockSql(boolean jobLocked) {
    // Only the job lock serializes shared-to-exclusive upgrades. Leave a busy orphan
    // for a sweep instead of letting two releases upgrade the same shared lock.
    return jobLocked ? RELEASE_LOCK_SQL : RELEASE_LOCK_SQL.subList(0, 1);
  }

  // The delete must seek the primary key too. A scan of the expiry index locks each hold it
  // reads, so it would wait on a hold that another transaction has locked. MySQL accepts an
  // index hint only in the multiple-table form of DELETE.
  @Override
  protected String deleteSingleHoldSql() {
    return """
    DELETE r FROM scheduler_business_key_reservation r FORCE INDEX (PRIMARY)
    WHERE r.business_key = ? AND r.owner_job_id = ? AND r.owner_table = 'QUEUE' AND r.held_claim_seq = ?
      AND r.held_until IS NOT NULL
    """;
  }

  @Override
  protected String deleteLockedSql(String placeholders) {
    return """
    DELETE r FROM scheduler_business_key_reservation r FORCE INDEX (PRIMARY)
    WHERE r.business_key IN (%s) AND r.owner_table = 'QUEUE' AND r.held_until IS NOT NULL
    """
        .formatted(placeholders);
  }
}
