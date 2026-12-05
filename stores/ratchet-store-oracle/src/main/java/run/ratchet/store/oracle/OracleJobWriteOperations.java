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

import static run.ratchet.store.util.JobWriteSupport.assignIdIfMissing;
import static run.ratchet.store.util.JobWriteSupport.checkHotField;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlIdempotencyKeys;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.JobWriteSupport;
import run.ratchet.store.util.RowValues;

final class OracleJobWriteOperations implements SqlJobCrudOperations.Writes {

  private static final int MAX_BULK_INSERT_ROWS = 500;

  // language=Oracle
  private static final String COLD_INSERT_PREFIX =
      """
      INSERT INTO scheduler_job (
        job_id, job_type, priority, max_retries, backoff_policy, backoff_param_ms,
        timeout_sec, cron_expr, zone_id, payload, params, idempotency_key,
        business_key, resource_name, on_success_payload, on_failure_payload, depends_on,
        superseded_by, created_at, caller_principal, trace_context, recurring_master_id,
        execution_target, encrypted_payload, encryption_key_id)
      VALUES
      """;

  private static final String COLD_INSERT_VALUES =
      """
      (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
              ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      """;

  private static final String COLD_INSERT_SQL = COLD_INSERT_PREFIX + COLD_INSERT_VALUES;

  // language=Oracle
  private static final String HOT_INSERT_PREFIX =
      """
      INSERT INTO scheduler_job_queue (
        job_id, status, job_type, priority, scheduled_time, business_key, timeout_sec,
        max_retries, attempts, picked_by, picked_at, paused_from_status, last_error,
        version, updated_at, signal_key, signal_timeout, signal_payload, signal_payload_type,
        signal_outcome, signal_rejection_reason, signal_delivered_at, signal_delivered_by,
        signal_delivery_id, execution_target)
      VALUES
      """;

  private static final String HOT_INSERT_VALUES =
      "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

  private static final String HOT_INSERT_SQL = HOT_INSERT_PREFIX + HOT_INSERT_VALUES;

  // language=Oracle
  private static final String BKRES_INSERT_PREFIX =
      """
      INSERT INTO scheduler_business_key_reservation
        (business_key, owner_job_id, owner_table, reserved_at)
      VALUES
      """;

  private static final String BKRES_INSERT_VALUES = "(?, ?, ?, ?)";

  private static final int IDX_HOT_RESOURCE_NAME = 9;
  private static final int IDX_HOT_ROW_VERSION = 10;

  private final OracleStoreContext ctx;
  private final OracleBusinessKeyReservations reservations;
  private final OracleTagOperations tags;

  OracleJobWriteOperations(
      OracleStoreContext ctx,
      OracleBusinessKeyReservations reservations,
      OracleTagOperations tags) {
    this.ctx = ctx;
    this.reservations = reservations;
    this.tags = tags;
  }

  @Override
  public JobEntity save(JobEntity job) {
    try {
      if (job.getId() == null) {
        saveInsert(job);
      } else {
        saveColdUpdate(job);
      }
      return job;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("save job", e);
    }
  }

  @Override
  public void bulkInsert(List<JobEntity> jobs) {
    try {
      if (jobs.isEmpty()) {
        return;
      }
      Instant now = Instant.now();
      Timestamp nowTs = Timestamp.from(now);

      for (JobEntity job : jobs) {
        assignIdIfMissing(job);
      }

      ctx.flushBeforeNativeClear();
      // Business keys go first, as in saveInsert, so both paths lock shared keys in one order.
      executeBusinessKeyBulkInsert(jobs, nowTs);
      SqlIdempotencyKeys.reserve(ctx, jobs, nowTs, SqlDialectCodec.ORACLE);
      executeColdBulkInsert(jobs, nowTs);
      executeHotBulkInsert(jobs, nowTs);
      executeTerminalBackfills(jobs, nowTs);

      ctx.em().clear();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("bulk insert jobs", e);
    }
    jobs.forEach(job -> job.setRowVersion(bornTerminal(job) ? 1 : 0));
    jobs.forEach(
        job -> {
          if (job.getVersion() == null) {
            job.setVersion(0);
          }
        });
  }

  @Override
  public JobEntity create(JobEntity job) {
    assignIdIfMissing(job);
    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
    saveInsert(job, false, now);
    // The cold INSERT binds the store clock even when the input supplied a creation time.
    job.setCreatedAt(now);
    return job;
  }

  void saveInsert(JobEntity job) {
    saveInsert(job, false);
  }

  @Override
  public void saveInsert(JobEntity job, boolean idempotencyKeyReserved) {
    assignIdIfMissing(job);
    saveInsert(job, idempotencyKeyReserved, Instant.now());
  }

  private void saveInsert(JobEntity job, boolean idempotencyKeyReserved, Instant now) {
    Timestamp nowTs = Timestamp.from(now);
    if (job.getCreatedAt() == null) {
      job.setCreatedAt(now);
    }
    if (job.getUpdatedAt() == null) {
      job.setUpdatedAt(now);
    }

    boolean recurring = job.getJobType() == JobExecutionType.RECURRING;
    boolean hasBkey = job.getBusinessKey() != null;
    boolean bornTerminal =
        job.getStatus() != null && OracleJobRowMapper.isTerminalStatus(job.getStatus());

    try {
      Query coldInsert = NativeQueries.create(ctx.em(), COLD_INSERT_SQL);
      bindColdInsert(coldInsert, job, nowTs);
      Query hotInsert = null;
      if (!bornTerminal && !recurring) {
        hotInsert = NativeQueries.create(ctx.em(), HOT_INSERT_SQL);
        bindHotInsert(hotInsert, job, nowTs);
      }
      if (hasBkey && !bornTerminal) {
        String ownerTable =
            recurring
                ? OracleBusinessKeyReservations.OWNER_TABLE_RECURRING
                : OracleBusinessKeyReservations.OWNER_TABLE_QUEUE;
        if (!reservations.tryReserve(job.getBusinessKey(), job.getId(), ownerTable)) {
          throw new BusinessKeyReservationConflictException(job.getBusinessKey());
        }
      }
      // Ordinary creation: business-key reservation, idempotency key, cold row, hot row.
      // Partition creation has already reserved the ledger key before partition metadata.
      if (!idempotencyKeyReserved && !tryReserveIdempotencyKey(job, nowTs)) {
        if (hasBkey && !bornTerminal) {
          reservations.deleteReservationByOwner(job.getId());
        }
        throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey());
      }
      coldInsert.executeUpdate();
      job.setRowVersion(0);
      if (bornTerminal) {
        executeColdTerminalBackfill(job, nowTs);
        job.setRowVersion(1);
        job.setTerminalStatus(job.getStatus());
      } else {
        if (!recurring) {
          hotInsert.executeUpdate();
          if (job.getVersion() == null) {
            job.setVersion(0);
          }
        }
      }
    } catch (RuntimeException e) {
      if (e instanceof BusinessKeyReservationConflictException
          || e instanceof DuplicateIdempotencyKeyException) {
        throw e;
      }
      if (ctx.constraintDetector().isDuplicateIdempotencyKey(e)) {
        throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey(), e);
      }
      throw ctx.translateTransientStoreException("create job", e);
    }

    if (job.getTags() != null && !job.getTags().isEmpty()) {
      tags.insertTags(job.getId(), job.getTags());
    }
  }

  @Override
  public boolean tryReserveIdempotencyKey(JobEntity job, Timestamp nowTs) {
    String sql =
        """
        INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_idempotency_key
          (idempotency_key)) */ INTO scheduler_idempotency_key
          (idempotency_key, original_job_id, reserved_at)
        VALUES (?, ?, ?)
        """;
    return NativeQueries.create(ctx.em(), sql)
            .setParameter(1, job.getIdempotencyKey())
            .setParameter(2, UuidRawConverter.toBytes(job.getId()))
            .setParameter(3, nowTs)
            .executeUpdate()
        == 1;
  }

  private void executeColdTerminalBackfill(JobEntity job, Timestamp nowTs) {
    // language=Oracle
    String sql =
        """
        UPDATE scheduler_job
        SET row_version = row_version + 1,
            canceled_claim_seq = NULL, terminal_status = ?, terminal_error = ?, total_attempts = ?, terminated_at = ?
        WHERE job_id = ?
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, job.getStatus().name())
        .setParameter(2, job.getLastError())
        .setParameter(3, job.getAttempts())
        .setParameter(4, nowTs)
        .setParameter(5, UuidRawConverter.toBytes(job.getId()))
        .executeUpdate();
  }

  // Save locks the queue row before the job row, like the CAS cancel gate and job completion,
  // so racing either operation waits instead of deadlocking.
  private void lockQueueRow(UUID id) {
    // language=Oracle
    String sql =
        """
        SELECT job_id FROM scheduler_job_queue WHERE job_id = ? FOR UPDATE
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidRawConverter.toBytes(id))
        .getResultList();
  }

  private void saveColdUpdate(JobEntity job) {
    lockQueueRow(job.getId());
    Object[] row = snapshotHotRow(job.getId());
    if (row == null) {
      throw new IllegalStateException("save() called on missing job id=" + job.getId());
    }
    if (job.getRowVersion() == null) {
      throw new IllegalArgumentException(
          "save() needs a job loaded from the store; rowVersion is null for job " + job.getId());
    }
    if (job.getRowVersion() != ((Number) row[IDX_HOT_ROW_VERSION]).intValue()) {
      throw new RatchetOptimisticLockException("Concurrent modification on job " + job.getId());
    }
    boolean scheduledTimeOnly = tryScheduledTimeOnlyHotUpdate(job, row);
    if (!scheduledTimeOnly && !tryHotMutationDispatch(job, row)) {
      guardAgainstHotMutation(job, row);
    }
    // Fast paths write only the queue row, so always update the job row too.

    // language=Oracle
    String sql =
        """
        UPDATE scheduler_job
        SET params = ?,
            on_success_payload = ?,
            on_failure_payload = ?,
            depends_on = ?,
            superseded_by = ?,
            resource_name = ?,
            row_version = row_version + 1
        WHERE job_id = ? AND row_version = ?
        """;
    boolean active = JobEncryption.activeFor(job);
    int updated =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, OracleJobRowMapper.paramsToJson(job, active))
            .setParameter(
                2,
                OracleJobRowMapper.callbackPayloadToJson(
                    job, job.getOnSuccessPayload(), ProtectedSurface.ON_SUCCESS_PAYLOAD, active))
            .setParameter(
                3,
                OracleJobRowMapper.callbackPayloadToJson(
                    job, job.getOnFailurePayload(), ProtectedSurface.ON_FAILURE_PAYLOAD, active))
            .setParameter(4, UuidRawConverter.toBytes(job.getDependsOn()))
            .setParameter(5, UuidRawConverter.toBytes(job.getSupersededBy()))
            .setParameter(6, job.getResourceName())
            .setParameter(7, UuidRawConverter.toBytes(job.getId()))
            .setParameter(8, ((Number) row[IDX_HOT_ROW_VERSION]).intValue())
            .executeUpdate();
    if (updated == 0) {
      throw new RatchetOptimisticLockException("Concurrent modification on job " + job.getId());
    }
    // A job whose resource changes leaves the old resource's waiting line.
    if (!Objects.equals(row[IDX_HOT_RESOURCE_NAME], job.getResourceName())) {
      deleteWaiter(job.getId());
    }
    // Advance the entity only after every statement of the save has succeeded.
    if (scheduledTimeOnly) {
      job.setVersion(((Number) row[7]).intValue() + 1);
    }
    job.setRowVersion(((Number) row[IDX_HOT_ROW_VERSION]).intValue() + 1);
  }

  private void bindColdInsert(Query q, JobEntity job, Timestamp nowTs) {
    bindColdInsert(q, job, nowTs, 1);
  }

  private int bindColdInsert(Query q, JobEntity job, Timestamp nowTs, int i) {
    boolean active = JobEncryption.activeFor(job);
    String keyId = JobEncryption.keyId(active);
    q.setParameter(i++, UuidRawConverter.toBytes(job.getId()));
    q.setParameter(i++, job.getJobType().name());
    q.setParameter(i++, job.getPriority().persistedCode());
    q.setParameter(i++, job.getMaxRetries());
    q.setParameter(i++, job.getBackoffPolicy().name());
    q.setParameter(i++, job.getBackoffParamMs());
    q.setParameter(i++, job.getTimeoutSec());
    q.setParameter(i++, JobWriteSupport.coerceCronExpr(job.getCronExpr()));
    q.setParameter(i++, JobWriteSupport.coerceZoneId(job.getZoneId()));
    q.setParameter(i++, OracleJobRowMapper.payloadToJson(job, active));
    q.setParameter(i++, OracleJobRowMapper.paramsToJson(job, active));
    q.setParameter(i++, job.getIdempotencyKey());
    q.setParameter(i++, job.getBusinessKey());
    q.setParameter(i++, job.getResourceName());
    q.setParameter(
        i++,
        OracleJobRowMapper.callbackPayloadToJson(
            job, job.getOnSuccessPayload(), ProtectedSurface.ON_SUCCESS_PAYLOAD, active));
    q.setParameter(
        i++,
        OracleJobRowMapper.callbackPayloadToJson(
            job, job.getOnFailurePayload(), ProtectedSurface.ON_FAILURE_PAYLOAD, active));
    q.setParameter(i++, UuidRawConverter.toBytes(job.getDependsOn()));
    q.setParameter(i++, UuidRawConverter.toBytes(job.getSupersededBy()));
    q.setParameter(i++, nowTs);
    q.setParameter(i++, job.getCallerPrincipal());
    q.setParameter(i++, OracleJobRowMapper.traceContextToJson(job));
    q.setParameter(i++, UuidRawConverter.toBytes(job.getRecurringMasterId()));
    q.setParameter(i++, job.getExecutionTarget());
    q.setParameter(i++, active);
    q.setParameter(i, keyId);
    return i + 1;
  }

  private void bindHotInsert(Query q, JobEntity job, Timestamp nowTs) {
    bindHotInsert(q, job, nowTs, 1);
  }

  private int bindHotInsert(Query q, JobEntity job, Timestamp nowTs, int i) {
    q.setParameter(i++, UuidRawConverter.toBytes(job.getId()));
    JobStatus s = job.getStatus() != null ? job.getStatus() : JobStatus.PENDING;
    q.setParameter(i++, s.name());
    q.setParameter(i++, job.getJobType().name());
    q.setParameter(i++, job.getPriority().persistedCode());
    Instant scheduled = job.getScheduledTime();
    q.setParameter(i++, scheduled != null ? Timestamp.from(scheduled) : nowTs);
    q.setParameter(i++, job.getBusinessKey());
    q.setParameter(i++, job.getTimeoutSec());
    q.setParameter(i++, job.getMaxRetries());
    q.setParameter(i++, job.getAttempts());
    q.setParameter(i++, job.getPickedBy());
    q.setParameter(i++, job.getPickedAt() != null ? Timestamp.from(job.getPickedAt()) : null);
    q.setParameter(
        i++, job.getPausedFromStatus() != null ? job.getPausedFromStatus().name() : null);
    q.setParameter(i++, job.getLastError());
    q.setParameter(i++, job.getVersion() != null ? job.getVersion() : 0);
    q.setParameter(i++, nowTs);
    q.setParameter(i++, job.getSignalKey());
    q.setParameter(
        i++, job.getSignalTimeout() != null ? Timestamp.from(job.getSignalTimeout()) : null);
    q.setParameter(i++, job.getSignalPayload());
    q.setParameter(i++, job.getSignalPayloadType());
    q.setParameter(i++, job.getSignalOutcome());
    q.setParameter(i++, job.getSignalRejectionReason());
    q.setParameter(
        i++,
        job.getSignalDeliveredAt() != null ? Timestamp.from(job.getSignalDeliveredAt()) : null);
    q.setParameter(i++, job.getSignalDeliveredBy());
    q.setParameter(i++, job.getSignalDeliveryId());
    q.setParameter(i, job.getExecutionTarget());
    return i + 1;
  }

  private void executeColdBulkInsert(List<JobEntity> jobs, Timestamp nowTs) {
    for (int start = 0; start < jobs.size(); start += MAX_BULK_INSERT_ROWS) {
      List<JobEntity> chunk =
          jobs.subList(start, Math.min(start + MAX_BULK_INSERT_ROWS, jobs.size()));
      Query query =
          NativeQueries.create(
              ctx.em(), COLD_INSERT_PREFIX + repeatValues(COLD_INSERT_VALUES, chunk.size()));
      int parameter = 1;
      for (JobEntity job : chunk) {
        parameter = bindColdInsert(query, job, nowTs, parameter);
      }
      query.executeUpdate();
    }
  }

  private void executeHotBulkInsert(List<JobEntity> jobs, Timestamp nowTs) {
    List<JobEntity> hotJobs =
        jobs.stream()
            .filter(job -> job.getJobType() != JobExecutionType.RECURRING)
            .filter(job -> !bornTerminal(job))
            .toList();
    for (int start = 0; start < hotJobs.size(); start += MAX_BULK_INSERT_ROWS) {
      List<JobEntity> chunk =
          hotJobs.subList(start, Math.min(start + MAX_BULK_INSERT_ROWS, hotJobs.size()));
      Query query =
          NativeQueries.create(
              ctx.em(), HOT_INSERT_PREFIX + repeatValues(HOT_INSERT_VALUES, chunk.size()));
      int parameter = 1;
      for (JobEntity job : chunk) {
        parameter = bindHotInsert(query, job, nowTs, parameter);
      }
      query.executeUpdate();
    }
  }

  private void executeTerminalBackfills(List<JobEntity> jobs, Timestamp nowTs) {
    for (JobEntity job : jobs) {
      if (bornTerminal(job)) {
        executeColdTerminalBackfill(job, nowTs);
        job.setTerminalStatus(job.getStatus());
      }
    }
  }

  private void executeBusinessKeyBulkInsert(List<JobEntity> jobs, Timestamp nowTs) {
    List<JobEntity> keyedJobs =
        jobs.stream()
            .filter(job -> job.getBusinessKey() != null)
            .filter(job -> !bornTerminal(job))
            .toList();
    for (int start = 0; start < keyedJobs.size(); start += MAX_BULK_INSERT_ROWS) {
      List<JobEntity> chunk =
          keyedJobs.subList(start, Math.min(start + MAX_BULK_INSERT_ROWS, keyedJobs.size()));
      Query query =
          NativeQueries.create(
              ctx.em(), BKRES_INSERT_PREFIX + repeatValues(BKRES_INSERT_VALUES, chunk.size()));
      int parameter = 1;
      for (JobEntity job : chunk) {
        parameter = reservations.bindInsert(query, job, nowTs, parameter);
      }
      query.executeUpdate();
    }
  }

  private static boolean bornTerminal(JobEntity job) {
    return job.getStatus() != null && OracleJobRowMapper.isTerminalStatus(job.getStatus());
  }

  private static String repeatValues(String values, int count) {
    return String.join(", ", Collections.nCopies(count, values));
  }

  private boolean tryScheduledTimeOnlyHotUpdate(JobEntity job, Object[] row) {
    UUID id = job.getId();
    if (row == null) {
      return false;
    }
    String storedStatus = (String) row[0];
    if (!"PENDING".equals(storedStatus) && !"WAITING".equals(storedStatus)) {
      return false;
    }
    Instant storedSched = RowValues.instantOrNull(row[1]);
    Instant incomingSched = job.getScheduledTime();
    if (Objects.equals(storedSched, incomingSched)) {
      return false;
    }
    if (!Objects.equals(JobStatus.valueOf(storedStatus), job.getStatus())
        || !Objects.equals(((Number) row[2]).intValue(), job.getAttempts())
        || !Objects.equals(row[3], job.getPickedBy())
        || !Objects.equals(RowValues.instantOrNull(row[4]), job.getPickedAt())
        || !Objects.equals(
            row[5] != null ? JobStatus.valueOf((String) row[5]) : null, job.getPausedFromStatus())
        || !Objects.equals(row[6], job.getLastError())
        || !Objects.equals(((Number) row[7]).intValue(), job.getVersion())) {
      return false;
    }
    // language=Oracle
    String updateSql =
        """
        UPDATE scheduler_job_queue
        SET scheduled_time = ?, updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), version = version + 1
        WHERE job_id = ? AND status = ? AND version = ?
        """;
    int updated =
        NativeQueries.create(ctx.em(), updateSql)
            .setParameter(1, incomingSched != null ? Timestamp.from(incomingSched) : null)
            .setParameter(2, UuidRawConverter.toBytes(id))
            .setParameter(3, storedStatus)
            .setParameter(4, ((Number) row[7]).intValue())
            .executeUpdate();
    if (updated == 0) {
      throw new RatchetOptimisticLockException("Concurrent modification on job " + id);
    }
    deleteWaiter(id);
    return true;
  }

  private void deleteWaiter(UUID id) {
    // language=Oracle
    String sql =
        """
        DELETE FROM scheduler_resource_waiter WHERE job_id = ?
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidRawConverter.toBytes(id))
        .executeUpdate();
  }

  private void updateHotLiveViaVersion(JobEntity incoming, int expectedVersion) {
    UUID id = incoming.getId();
    JobStatus status = incoming.getStatus() != null ? incoming.getStatus() : JobStatus.PENDING;
    // language=Oracle
    String sql =
        """
        UPDATE scheduler_job_queue
        SET status = ?, scheduled_time = ?, attempts = ?, picked_by = ?, picked_at = ?,
            paused_from_status = ?, last_error = ?, version = version + 1,
            updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
        WHERE job_id = ? AND version = ?
        """;
    int updated =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, status.name())
            .setParameter(
                2,
                incoming.getScheduledTime() != null
                    ? Timestamp.from(incoming.getScheduledTime())
                    : null)
            .setParameter(3, incoming.getAttempts())
            .setParameter(4, incoming.getPickedBy())
            .setParameter(
                5, incoming.getPickedAt() != null ? Timestamp.from(incoming.getPickedAt()) : null)
            .setParameter(
                6,
                incoming.getPausedFromStatus() != null
                    ? incoming.getPausedFromStatus().name()
                    : null)
            .setParameter(7, incoming.getLastError())
            .setParameter(8, UuidRawConverter.toBytes(id))
            .setParameter(9, expectedVersion)
            .executeUpdate();
    if (updated == 0) {
      throw new RatchetOptimisticLockException("Concurrent modification on job " + id);
    }
    // Mirrors the committed value for normal callers. If the surrounding JTA transaction rolls
    // back, callers must discard or reload this entity instance.
    incoming.setVersion(expectedVersion + 1);
  }

  private void terminalizeViaSave(JobEntity incoming, int expectedVersion) {
    UUID id = incoming.getId();
    // Read the authoritative sequence while the queue row is locked, before deleting it.
    List<?> sequences =
        NativeQueries.create(
                ctx.em(),
                """
                SELECT claim_seq, status FROM scheduler_job_queue
                WHERE job_id = ? AND version = ?
                FOR UPDATE
                """)
            .setParameter(1, UuidRawConverter.toBytes(id))
            .setParameter(2, expectedVersion)
            .getResultList();
    if (sequences.isEmpty()) {
      throw new RatchetOptimisticLockException("Concurrent modification on job " + id);
    }
    Object[] hot = (Object[]) sequences.get(0);
    long claimSeq = ((Number) hot[0]).longValue();
    Long canceledClaimSeq =
        incoming.getStatus() == JobStatus.CANCELED && "RUNNING".equals(hot[1]) ? claimSeq : null;
    int deleted =
        NativeQueries.create(
                ctx.em(), "DELETE FROM scheduler_job_queue WHERE job_id = ? AND version = ?")
            .setParameter(1, UuidRawConverter.toBytes(id))
            .setParameter(2, expectedVersion)
            .executeUpdate();
    if (deleted == 0) {
      throw new RatchetOptimisticLockException("Concurrent modification on job " + id);
    }
    // Oracle cannot bind a value over 32 KB inside a function; use a plain assignment.
    // language=Oracle
    String updateSql =
        """
        UPDATE scheduler_job
        SET terminal_status = ?,
            claim_seq = ?,
            canceled_claim_seq = ?,
            terminal_error = ?,
            terminated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
        WHERE job_id = ? AND terminal_status IS NULL
        """;
    NativeQueries.create(ctx.em(), updateSql)
        .setParameter(1, incoming.getStatus().name())
        .setParameter(2, claimSeq)
        .setParameter(3, canceledClaimSeq)
        .setParameter(4, incoming.getLastError())
        .setParameter(5, UuidRawConverter.toBytes(id))
        .executeUpdate();
    reservations.deleteReservationByOwner(id);
    // Mirrors the committed value for normal callers. If the surrounding JTA transaction rolls
    // back, callers must discard or reload this entity instance.
    incoming.setVersion(expectedVersion + 1);
    incoming.setTerminalStatus(incoming.getStatus());
  }

  @SuppressWarnings("unchecked")
  private Object[] snapshotHotRow(UUID id) {
    // language=Oracle
    String sql =
        """
        SELECT q.status, q.scheduled_time, q.attempts, q.picked_by, q.picked_at,
               q.paused_from_status, q.last_error, q.version,
               c.terminal_status, c.resource_name, c.row_version
        FROM scheduler_job c
        LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
        WHERE c.job_id = ?
        FOR UPDATE
        """;
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidRawConverter.toBytes(id))
            .getResultList();
    return rows.isEmpty() ? null : rows.get(0);
  }

  private void guardAgainstHotMutation(JobEntity incoming, Object[] row) {
    UUID id = incoming.getId();
    String qStatus = (String) row[0];
    String terminal = (String) row[8];

    if (qStatus != null) {
      JobStatus storedStatus = JobStatus.valueOf(qStatus);
      checkHotField(id, "status", incoming.getStatus(), storedStatus);
      checkHotField(
          id, "scheduledTime", incoming.getScheduledTime(), RowValues.instantOrNull(row[1]));
      Integer storedAttempts = ((Number) row[2]).intValue();
      checkHotField(id, "attempts", incoming.getAttempts(), storedAttempts);
      checkHotField(id, "pickedBy", incoming.getPickedBy(), row[3]);
      checkHotField(id, "pickedAt", incoming.getPickedAt(), RowValues.instantOrNull(row[4]));
      String pausedFrom = (String) row[5];
      JobStatus storedPausedFrom = pausedFrom != null ? JobStatus.valueOf(pausedFrom) : null;
      checkHotField(id, "pausedFromStatus", incoming.getPausedFromStatus(), storedPausedFrom);
      checkHotField(id, "lastError", incoming.getLastError(), RowValues.stringOrNull(row[6]));
      Integer storedVersion = ((Number) row[7]).intValue();
      if (!Objects.equals(incoming.getVersion(), storedVersion)) {
        throw new RatchetOptimisticLockException("Concurrent modification on job " + id);
      }
      return;
    }

    if (terminal != null) {
      JobStatus storedTerminal = JobStatus.valueOf(terminal);
      if (incoming.getTerminalStatus() != storedTerminal) {
        throw new RatchetOptimisticLockException("Concurrent modification on job " + id);
      }
      JobStatus incomingStatus = incoming.getStatus();
      if (incomingStatus != null && incomingStatus != storedTerminal) {
        throw new IllegalStateException(
            "save() rejected: cannot mutate terminal job id="
                + id
                + " (terminal="
                + terminal
                + ", incoming.status="
                + incomingStatus
                + "). Use resetFailedToPending or markJobFailedTerminal.");
      }
      return;
    }
  }

  private boolean tryHotMutationDispatch(JobEntity incoming, Object[] row) {
    UUID id = incoming.getId();
    if (row == null) {
      return false;
    }
    String hotStatusStr = (String) row[0];
    String terminalStr = (String) row[8];
    if (terminalStr != null || hotStatusStr == null) {
      return false;
    }

    JobStatus storedStatus = JobStatus.valueOf(hotStatusStr);
    Instant storedSched = RowValues.instantOrNull(row[1]);
    int storedAttempts = ((Number) row[2]).intValue();
    Object storedPickedBy = row[3];
    Instant storedPickedAt = RowValues.instantOrNull(row[4]);
    String storedPausedFromStr = (String) row[5];
    JobStatus storedPausedFrom =
        storedPausedFromStr != null ? JobStatus.valueOf(storedPausedFromStr) : null;
    String storedLastError = RowValues.stringOrNull(row[6]);
    int storedVersion = ((Number) row[7]).intValue();

    boolean statusDiffers = incoming.getStatus() != null && incoming.getStatus() != storedStatus;
    boolean anyHotFieldDiffers =
        statusDiffers
            || !Objects.equals(incoming.getScheduledTime(), storedSched)
            || incoming.getAttempts() != storedAttempts
            || !Objects.equals(incoming.getPickedBy(), storedPickedBy)
            || !Objects.equals(incoming.getPickedAt(), storedPickedAt)
            || !Objects.equals(incoming.getPausedFromStatus(), storedPausedFrom)
            || !Objects.equals(incoming.getLastError(), storedLastError);

    if (!anyHotFieldDiffers) {
      return false;
    }

    Integer incomingVersion = incoming.getVersion();
    if (incomingVersion != null && incomingVersion.intValue() != storedVersion) {
      throw new RatchetOptimisticLockException("Concurrent modification on job " + id);
    }

    if (statusDiffers && incoming.getStatus().isTerminal()) {
      terminalizeViaSave(incoming, storedVersion);
    } else {
      updateHotLiveViaVersion(incoming, storedVersion);
      if (!Objects.equals(incoming.getScheduledTime(), storedSched)) {
        deleteWaiter(id);
      }
    }
    return true;
  }
}
