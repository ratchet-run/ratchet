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

import static run.ratchet.store.entity.JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE;
import static run.ratchet.store.entity.JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE;
import static run.ratchet.store.mysql.MysqlBusinessKeyReservations.DELETE_RESERVATIONS_CHUNK_SIZE;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.ExhaustedOrphan;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.util.RowValues;

final class MysqlJobDeleteOperations implements SqlJobCrudOperations.Deletes {

  private final MysqlStoreContext ctx;
  private final MysqlBusinessKeyReservations reservations;

  MysqlJobDeleteOperations(MysqlStoreContext ctx, MysqlBusinessKeyReservations reservations) {
    this.ctx = ctx;
    this.reservations = reservations;
  }

  @Override
  public void delete(UUID id) {
    try {
      lockDeleteRows(List.of(id));
      if (!reservations.heldOwners(List.of(id)).isEmpty()) {
        throw new IllegalStateException(
            "Job " + id + " cannot be deleted while its business key is held");
      }
      reservations.deleteReservationByOwner(id);
      // language=MySQL
      String sql = "DELETE FROM scheduler_job WHERE job_id = ?";
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, UuidByteArrayConverter.toBytes(id))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete job", e);
    }
  }

  private void lockDeleteRows(List<UUID> ids) {
    List<UUID> ordered =
        ids.stream().distinct().sorted(Comparator.comparing(UUID::toString)).toList();
    // Queue rows precede job rows, which precede reservation reads and writes.
    for (String table : List.of("scheduler_job_queue", "scheduler_job")) {
      for (int start = 0; start < ordered.size(); start += DELETE_RESERVATIONS_CHUNK_SIZE) {
        List<UUID> chunk =
            ordered.subList(
                start, Math.min(start + DELETE_RESERVATIONS_CHUNK_SIZE, ordered.size()));
        String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
        Query query =
            NativeQueries.create(
                ctx.em(),
                "SELECT job_id FROM "
                    + table
                    + " FORCE INDEX (PRIMARY) WHERE job_id IN ("
                    + placeholders
                    + ") ORDER BY job_id FOR UPDATE");
        int parameter = 1;
        for (UUID id : chunk) query.setParameter(parameter++, UuidByteArrayConverter.toBytes(id));
        query.getResultList();
      }
    }
  }

  @Override
  public int deleteJobsByIds(List<UUID> ids) {
    try {
      if (ids.isEmpty()) {
        return 0;
      }
      lockDeleteRows(ids);
      List<UUID> held = reservations.heldOwners(ids);
      ids = ids.stream().filter(id -> !held.contains(id)).toList();
      if (ids.isEmpty()) return 0;
      reservations.deleteReservationsByOwners(ids);
      int deleted = 0;
      for (int start = 0; start < ids.size(); start += DELETE_RESERVATIONS_CHUNK_SIZE) {
        List<UUID> chunk =
            ids.subList(start, Math.min(start + DELETE_RESERVATIONS_CHUNK_SIZE, ids.size()));
        String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
        Query jobDelete =
            NativeQueries.create(
                ctx.em(), "DELETE FROM scheduler_job WHERE job_id IN (" + placeholders + ")");
        bindUuidList(jobDelete, chunk, 1);
        deleted += jobDelete.executeUpdate();
      }
      return deleted;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete jobs by ids", e);
    }
  }

  @Override
  public int deleteTerminalJobsByIds(List<UUID> ids) {
    try {
      if (ids.isEmpty()) {
        return 0;
      }
      reservations.deleteReservationsByOwners(ids);
      String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
      // language=MySQL
      String jobSql =
          "DELETE FROM scheduler_job WHERE job_id IN ("
              + placeholders
              + ") AND terminal_status IS NOT NULL";
      Query jobDelete = NativeQueries.create(ctx.em(), jobSql);
      bindUuidList(jobDelete, ids, 1);
      return jobDelete.executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete terminal jobs by ids", e);
    }
  }

  @Override
  public int deleteDlqOlderThan(Instant cutoff) {
    /*
     * Transaction contract: this method is reached through SqlJobStoreImpl's REQUIRED boundary.
     * The reservation cleanup and cold-row delete must commit or roll back together.
     */
    try {
      // language=MySQL
      String eligibility =
          """
          WHERE terminal_status = 'FAILED'
            AND terminated_at < ?
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch pb
              JOIN scheduler_partition_set ps ON ps.set_id = pb.partition_set_id
              WHERE pb.partition_set_id IS NOT NULL AND ps.sealed_generation < pb.generation
                AND (scheduler_job.job_id = pb.batch_id OR (scheduler_job.job_type = 'BATCH_CHILD' AND scheduler_job.depends_on = pb.batch_id)))
          """;
      Timestamp cutoffTimestamp = Timestamp.from(cutoff);
      List<?> idRows =
          NativeQueries.create(ctx.em(), "SELECT job_id FROM scheduler_job " + eligibility)
              .setParameter(1, cutoffTimestamp)
              .getResultList();
      if (idRows.isEmpty()) {
        return 0;
      }
      List<UUID> ids =
          idRows.stream()
              .map(MysqlJobRowMapper::uuidOrNull)
              .sorted(Comparator.comparing(UUID::toString))
              .toList();
      // FAILED rows have no live queue entry. Use the same cold-row lock as retry before it
      // inserts a queue row, and avoid locking a missing queue key.
      List<UUID> eligible = new ArrayList<>();
      for (int start = 0; start < ids.size(); start += DELETE_RESERVATIONS_CHUNK_SIZE) {
        List<UUID> chunk =
            ids.subList(start, Math.min(start + DELETE_RESERVATIONS_CHUNK_SIZE, ids.size()));
        String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
        Query recheck =
            NativeQueries.create(
                ctx.em(),
                "SELECT job_id FROM scheduler_job FORCE INDEX (PRIMARY) "
                    + eligibility
                    + " AND job_id IN ("
                    + placeholders
                    + ") ORDER BY job_id FOR UPDATE");
        recheck.setParameter(1, cutoffTimestamp);
        bindUuidList(recheck, chunk, 2);
        for (Object row : recheck.getResultList()) {
          eligible.add(MysqlJobRowMapper.uuidOrNull(row));
        }
      }

      int deleted = 0;
      for (int start = 0; start < eligible.size(); start += DELETE_RESERVATIONS_CHUNK_SIZE) {
        List<UUID> chunk =
            eligible.subList(
                start, Math.min(start + DELETE_RESERVATIONS_CHUNK_SIZE, eligible.size()));
        reservations.deleteReservationsByOwners(chunk);
        String eligiblePlaceholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
        Query jobDelete =
            NativeQueries.create(
                ctx.em(),
                "DELETE FROM scheduler_job "
                    + eligibility
                    + " AND job_id IN ("
                    + eligiblePlaceholders
                    + ")");
        jobDelete.setParameter(1, cutoffTimestamp);
        bindUuidList(jobDelete, chunk, 2);
        int chunkDeleted = jobDelete.executeUpdate();
        if (chunkDeleted != chunk.size()) {
          throw new RatchetTransientStoreException("DLQ purge eligibility changed during deletion");
        }
        deleted += chunkDeleted;
      }
      return deleted;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete dlq older than", e);
    }
  }

  private static void bindUuidList(Query query, List<UUID> ids, int startParam) {
    int parameter = startParam;
    for (UUID id : ids) {
      query.setParameter(parameter++, UuidByteArrayConverter.toBytes(id));
    }
  }

  @Override
  public Optional<JobEntity> findOrphanCompletionSnapshot(UUID jobId) {
    String sql =
        """
        SELECT j.job_type, j.depends_on, q.claim_seq, q.picked_by, q.attempts, j.max_retries,
               j.priority, j.business_key, j.recurring_master_id, j.row_version
        FROM scheduler_job j JOIN scheduler_job_queue q ON q.job_id = j.job_id
        WHERE j.job_id = ?
        """;
    List<?> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
            .getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    Object[] row = (Object[]) rows.get(0);
    JobEntity snapshot = new JobEntity();
    snapshot.setId(jobId);
    snapshot.setStatus(JobStatus.RUNNING);
    snapshot.setJobType(JobExecutionType.valueOf(row[0].toString()));
    snapshot.setDependsOn(MysqlJobRowMapper.uuidOrNull(row[1]));
    snapshot.setClaimSeq(((Number) row[2]).longValue());
    snapshot.setPickedBy(row[3] == null ? null : row[3].toString());
    snapshot.setAttempts(((Number) row[4]).intValue());
    snapshot.setMaxRetries(((Number) row[5]).intValue());
    snapshot.setPriority(RowValues.safeJobPriority(((Number) row[6]).intValue()));
    snapshot.setBusinessKey(RowValues.stringOrNull(row[7]));
    snapshot.setRecurringMasterId(MysqlJobRowMapper.uuidOrNull(row[8]));
    snapshot.setRowVersion(((Number) row[9]).intValue());
    return Optional.of(snapshot);
  }

  @Override
  public int closeStaleExecutions(Instant cutoff, int limit) {
    if (limit <= 0) {
      return 0;
    }
    try {
      String sql =
          """
          UPDATE scheduler_job_execution e
          SET status = 'FAILED', ended_at = NOW(3), error_message = ?
          WHERE e.status = 'RUNNING' AND e.started_at < ?
              AND NOT EXISTS (SELECT 1 FROM scheduler_job_queue q
                WHERE q.job_id = e.job_id AND (q.status = 'RUNNING' OR q.updated_at >= ?))
              AND NOT EXISTS (SELECT 1 FROM scheduler_job j
                WHERE j.job_id = e.job_id AND j.terminated_at >= ?)
          ORDER BY e.started_at LIMIT ?
          """;
      Timestamp cutoffTimestamp = Timestamp.from(cutoff);
      Query query = NativeQueries.create(ctx.em(), sql);
      query.setParameter(1, STALE_EXECUTION_ERROR_MESSAGE);
      query.setParameter(2, cutoffTimestamp);
      query.setParameter(3, cutoffTimestamp);
      query.setParameter(4, cutoffTimestamp);
      query.setParameter(5, limit);
      ctx.flushBeforeNativeClear();
      int closed = query.executeUpdate();
      ctx.em().clear();
      return closed;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("close stale executions", e);
    }
  }

  @Override
  public OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int maxCrashRedeliveries, int limit) {
    if (limit <= 0) {
      return OrphanRecovery.none();
    }
    String predicate =
        """
        status = 'RUNNING'
            AND (
              picked_by IS NULL OR picked_by NOT IN (
                SELECT node_id FROM scheduler_node
                WHERE heartbeat_ts >= ?
              )
            )
            AND picked_at < ?
        """;
    Timestamp cutoffTimestamp = Timestamp.from(cutoff);
    return recoverOrphans(
        predicate,
        List.of(cutoffTimestamp, cutoffTimestamp),
        maxCrashRedeliveries,
        limit,
        false,
        cutoffTimestamp);
  }

  @Override
  public OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit) {
    if (limit <= 0) {
      return OrphanRecovery.none();
    }
    return recoverOrphans(
        "status = 'RUNNING' AND picked_by = ?",
        List.of(nodeId),
        maxCrashRedeliveries,
        limit,
        true,
        null);
  }

  private OrphanRecovery recoverOrphans(
      String predicate,
      List<?> parameters,
      int maxCrashRedeliveries,
      int limit,
      boolean releaseOwner,
      Timestamp liveSince) {
    try {
      // One page per transaction. Read candidates without locks, then lock only those queue
      // rows by primary key in job_id order, matching terminal completion. Updates use these ids.
      // Periodic confirmation locks candidate owners' node rows until this page commits, so a
      // heartbeat committed after the candidate read is seen and later heartbeats wait.
      // LOCK IN SHARE MODE also works on MariaDB, which rejects FOR SHARE.
      Query candidates =
          NativeQueries.create(
              ctx.em(),
              "SELECT job_id FROM scheduler_job_queue FORCE INDEX (idx_queue_orphan) WHERE "
                  + predicate
                  + " ORDER BY picked_at LIMIT ?");
      bindPredicate(candidates, parameters, 1);
      candidates.setParameter(parameters.size() + 1, limit);
      ctx.flushBeforeNativeClear();
      List<?> candidateRows = candidates.getResultList();
      if (candidateRows.isEmpty()) {
        return OrphanRecovery.none();
      }
      List<UUID> ids = new ArrayList<>(candidateRows.size());
      for (Object row : candidateRows) {
        ids.add(MysqlJobRowMapper.uuidOrNull(row));
      }
      int count = 0;
      List<ExhaustedOrphan> exhausted = new ArrayList<>();
      int released = 0;
      String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
      String ownerLive =
          liveSince != null
              ? """
              EXISTS (
                SELECT 1 FROM scheduler_node n FORCE INDEX (PRIMARY)
                WHERE n.node_id = scheduler_job_queue.picked_by AND n.heartbeat_ts >= ?
                LOCK IN SHARE MODE
              ) AS owner_live
              """
              : "0 AS owner_live";
      Query lock =
          NativeQueries.create(
              ctx.em(),
              "SELECT job_id, claim_seq, crash_count, picked_by, "
                  + ownerLive
                  + " FROM scheduler_job_queue FORCE INDEX (PRIMARY) WHERE job_id IN ("
                  + placeholders
                  + ") AND "
                  + predicate
                  + " ORDER BY job_id FOR UPDATE");
      int offset = liveSince != null ? 2 : 1;
      if (liveSince != null) {
        lock.setParameter(1, liveSince);
      }
      bindUuidList(lock, ids, offset);
      bindPredicate(lock, parameters, ids.size() + offset);
      List<?> lockedRows = lock.getResultList();
      List<UUID> confirmed = new ArrayList<>();
      List<UUID> resettable = new ArrayList<>();
      List<UUID> exhaustedIds = new ArrayList<>();
      for (Object result : lockedRows) {
        Object[] row = (Object[]) result;
        if (((Number) row[4]).intValue() != 0) {
          continue;
        }
        UUID id = MysqlJobRowMapper.uuidOrNull(row[0]);
        int crashCount = ((Number) row[2]).intValue();
        confirmed.add(id);
        if (crashCount < maxCrashRedeliveries) {
          resettable.add(id);
        } else {
          exhaustedIds.add(id);
          exhausted.add(
              new ExhaustedOrphan(
                  id,
                  ((Number) row[1]).longValue(),
                  crashCount,
                  row[3] == null ? null : row[3].toString()));
        }
      }
      if (confirmed.isEmpty()) {
        return new OrphanRecovery(candidateRows.size(), 0, 0, List.of());
      }
      Query close =
          NativeQueries.create(
              ctx.em(),
              """
              UPDATE scheduler_job_execution
              SET status = 'FAILED', ended_at = NOW(3), error_message = ?
              WHERE status = 'RUNNING' AND job_id IN (
              """
                  + String.join(",", Collections.nCopies(confirmed.size(), "?"))
                  + ")");
      close.setParameter(1, ORPHAN_RECOVERY_ERROR_MESSAGE);
      bindUuidList(close, confirmed, 2);
      close.executeUpdate();
      if (!resettable.isEmpty()) {
        Query reset =
            NativeQueries.create(
                ctx.em(),
                """
                UPDATE scheduler_job_queue FORCE INDEX (PRIMARY)
                SET status = 'PENDING', picked_by = NULL, picked_at = NULL,
                    crash_count = crash_count + 1, updated_at = NOW(3), version = version + 1
                WHERE job_id IN (
                """
                    + String.join(",", Collections.nCopies(resettable.size(), "?"))
                    + ") AND status = 'RUNNING' ORDER BY job_id");
        bindUuidList(reset, resettable, 1);
        count += reset.executeUpdate();
      }
      if (releaseOwner && !exhaustedIds.isEmpty()) {
        Query release =
            NativeQueries.create(
                ctx.em(),
                """
                UPDATE scheduler_job_queue FORCE INDEX (PRIMARY)
                SET picked_by = NULL, version = version + 1
                WHERE job_id IN (
                """
                    + String.join(",", Collections.nCopies(exhaustedIds.size(), "?"))
                    + ") ORDER BY job_id");
        bindUuidList(release, exhaustedIds, 1);
        released = release.executeUpdate();
      }

      if (!releaseOwner && !exhaustedIds.isEmpty()) {
        Query defer =
            NativeQueries.create(
                ctx.em(),
                """
                UPDATE scheduler_job_queue FORCE INDEX (PRIMARY)
                SET picked_at = ?, updated_at = ?, version = version + 1
                WHERE job_id IN (
                """
                    + String.join(",", Collections.nCopies(exhaustedIds.size(), "?"))
                    + ") ORDER BY job_id");
        Timestamp now = Timestamp.from(Instant.now());
        defer.setParameter(1, now);
        defer.setParameter(2, now);
        bindUuidList(defer, exhaustedIds, 3);
        defer.executeUpdate();
      }
      ctx.em().clear();
      exhausted.sort(Comparator.comparingInt(row -> ids.indexOf(row.jobId())));
      return new OrphanRecovery(
          candidateRows.size(), count, released, releaseOwner ? List.of() : List.copyOf(exhausted));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("recover orphan jobs", e);
    }
  }

  private static void bindPredicate(Query query, List<?> parameters, int index) {
    for (Object parameter : parameters) {
      query.setParameter(index++, parameter);
    }
  }

  @Override
  public int releaseBusinessKeyHolds(List<String> nodeIds) {
    return reservations.releaseBusinessKeyHolds(nodeIds);
  }

  @Override
  public int deleteExpiredBusinessKeyHolds(Instant now, int limit) {
    return reservations.deleteExpiredBusinessKeyHolds(now, limit);
  }
}
