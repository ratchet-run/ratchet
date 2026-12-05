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

import static run.ratchet.store.entity.JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE;
import static run.ratchet.store.entity.JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE;
import static run.ratchet.store.sqlserver.SqlserverBusinessKeyReservations.DELETE_RESERVATIONS_CHUNK_SIZE;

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
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ExhaustedOrphan;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.store.util.RowValues;

final class SqlserverJobDeleteOperations implements SqlJobCrudOperations.Deletes {

  private final SqlserverStoreContext ctx;
  private final SqlserverBusinessKeyReservations reservations;

  SqlserverJobDeleteOperations(
      SqlserverStoreContext ctx, SqlserverBusinessKeyReservations reservations) {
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
      // language=SQL Server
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
                    + " WITH (UPDLOCK, ROWLOCK) WHERE job_id IN ("
                    + placeholders
                    + ") ORDER BY job_id");
        int parameter = 1;
        for (UUID id : chunk) query.setParameter(parameter++, UuidByteArrayConverter.toBytes(id));
        query.getResultList();
      }
    }
  }

  @Override
  public int deleteJobsByIds(List<UUID> ids) {
    if (ids.isEmpty()) {
      return 0;
    }
    try {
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
    if (ids.isEmpty()) {
      return 0;
    }
    try {
      reservations.deleteReservationsByOwners(ids);
      String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
      // language=SQL Server
      String sql =
          "DELETE FROM scheduler_job WHERE job_id IN ("
              + placeholders
              + ") AND terminal_status IS NOT NULL";
      Query jobDelete = NativeQueries.create(ctx.em(), sql);
      bindUuidParameters(jobDelete, ids);
      return jobDelete.executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete terminal jobs by ids", e);
    }
  }

  @Override
  public int deleteDlqOlderThan(Instant cutoff) {
    try {
      // language=SQL Server
      String deleteSql =
          """
          DELETE FROM scheduler_job
          WHERE terminal_status = 'FAILED'
            AND terminated_at < ?
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch pb
              JOIN scheduler_partition_set ps ON ps.set_id = pb.partition_set_id
              WHERE pb.partition_set_id IS NOT NULL AND ps.sealed_generation < pb.generation
                AND (scheduler_job.job_id = pb.batch_id OR (scheduler_job.job_type = 'BATCH_CHILD' AND scheduler_job.depends_on = pb.batch_id)))
          """;
      return NativeQueries.create(ctx.em(), deleteSql)
          .setParameter(1, SqlserverTimestamps.microTimestamp(cutoff))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete dlq older than cutoff", e);
    }
  }

  private static void bindUuidParameters(Query query, List<UUID> ids) {
    int parameter = 1;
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
    snapshot.setDependsOn(SqlserverJobRowMapper.uuidOrNull(row[1]));
    snapshot.setClaimSeq(((Number) row[2]).longValue());
    snapshot.setPickedBy(row[3] == null ? null : row[3].toString());
    snapshot.setAttempts(((Number) row[4]).intValue());
    snapshot.setMaxRetries(((Number) row[5]).intValue());
    snapshot.setPriority(RowValues.safeJobPriority(((Number) row[6]).intValue()));
    snapshot.setBusinessKey(RowValues.stringOrNull(row[7]));
    snapshot.setRecurringMasterId(SqlserverJobRowMapper.uuidOrNull(row[8]));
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
          UPDATE scheduler_job_execution
          SET status = 'FAILED', ended_at = SYSUTCDATETIME(), error_message = ?
          WHERE status = 'RUNNING' AND id IN (
            SELECT TOP (?) e.id FROM scheduler_job_execution e
            WHERE e.status = 'RUNNING' AND e.started_at < ?
              AND NOT EXISTS (SELECT 1 FROM scheduler_job_queue q
                WHERE q.job_id = e.job_id AND (q.status = 'RUNNING' OR q.updated_at >= ?))
              AND NOT EXISTS (SELECT 1 FROM scheduler_job j
                WHERE j.job_id = e.job_id AND j.terminated_at >= ?)
            ORDER BY e.started_at
          )
          """;
      Timestamp cutoffTimestamp = SqlserverTimestamps.microTimestamp(cutoff);
      Query query = NativeQueries.create(ctx.em(), sql);
      query.setParameter(1, STALE_EXECUTION_ERROR_MESSAGE);
      query.setParameter(2, limit);
      query.setParameter(3, cutoffTimestamp);
      query.setParameter(4, cutoffTimestamp);
      query.setParameter(5, cutoffTimestamp);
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
            AND NOT EXISTS (
              SELECT 1 FROM scheduler_node n
              WHERE n.node_id = scheduler_job_queue.picked_by
                AND n.heartbeat_ts >= ?
            )
            AND picked_at < ?
        """;
    Timestamp cutoffTimestamp = SqlserverTimestamps.microTimestamp(cutoff);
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
      // HOLDLOCK retains locks even on stale node rows rejected by the heartbeat comparison;
      // REPEATABLEREAD releases those locks. Only candidate owners' heartbeats wait.
      // Queue writes use FORCESEEK with INDEX: SQL Server disallows parameterized FORCESEEK
      // on an UPDATE target. Both forms seek the primary key rather than idx_queue_orphan.
      int count = 0;
      List<ExhaustedOrphan> exhausted = new ArrayList<>();
      int released = 0;
      Query candidates =
          NativeQueries.create(
              ctx.em(),
              "SELECT TOP ("
                  + limit
                  + ") job_id FROM scheduler_job_queue WITH (INDEX(idx_queue_orphan)) WHERE "
                  + predicate
                  + " ORDER BY picked_at");
      bindPredicate(candidates, parameters, 1);
      ctx.flushBeforeNativeClear();
      List<?> candidateRows = candidates.getResultList();
      if (candidateRows.isEmpty()) {
        return OrphanRecovery.none();
      }
      List<UUID> ids = new ArrayList<>(candidateRows.size());
      for (Object row : candidateRows) {
        ids.add(SqlserverJobRowMapper.uuidOrNull(row));
      }
      String ownerCheck =
          liveSince == null
              ? "0 AS owner_live"
              : """
              CASE WHEN EXISTS (
                SELECT 1 FROM scheduler_node n
                    WITH (HOLDLOCK, ROWLOCK, FORCESEEK(pk_scheduler_node(node_id)))
                WHERE n.node_id = scheduler_job_queue.picked_by AND n.heartbeat_ts >= ?
              ) THEN 1 ELSE 0 END AS owner_live
              """;
      String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
      Query lock =
          NativeQueries.create(
              ctx.em(),
              """
                  SELECT job_id, claim_seq, crash_count, picked_by,
                  """
                  + ownerCheck
                  + " "
                  + """
                      FROM scheduler_job_queue
                          WITH (UPDLOCK, ROWLOCK, FORCESEEK(pk_scheduler_job_queue(job_id)))
                      WHERE job_id IN (
                      """
                  + placeholders
                  + ") AND "
                  + predicate
                  + " ORDER BY job_id");
      int index = 1;
      if (liveSince != null) lock.setParameter(index++, liveSince);
      bindUuidList(lock, ids, index);
      bindPredicate(lock, parameters, ids.size() + index);
      List<UUID> confirmed = new ArrayList<>();
      List<UUID> resettable = new ArrayList<>();
      List<UUID> exhaustedIds = new ArrayList<>();
      for (Object result : lock.getResultList()) {
        Object[] row = (Object[]) result;
        if (((Number) row[4]).intValue() != 0) continue;
        UUID id = SqlserverJobRowMapper.uuidOrNull(row[0]);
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
                  SET status = 'FAILED', ended_at = SYSUTCDATETIME(), error_message = ?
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
                    UPDATE q
                    SET status = 'PENDING', picked_by = NULL, picked_at = NULL,
                        crash_count = crash_count + 1, updated_at = SYSUTCDATETIME(),
                        version = q.version + 1
                    FROM scheduler_job_queue q WITH (FORCESEEK, INDEX(pk_scheduler_job_queue))
                    WHERE q.job_id IN (
                    """
                    + String.join(",", Collections.nCopies(resettable.size(), "?"))
                    + ") AND q.status = 'RUNNING'");
        bindUuidList(reset, resettable, 1);
        count += reset.executeUpdate();
      }
      if (releaseOwner && !exhaustedIds.isEmpty()) {
        Query release =
            NativeQueries.create(
                ctx.em(),
                """
                    UPDATE q SET picked_by = NULL, version = q.version + 1
                    FROM scheduler_job_queue q WITH (FORCESEEK, INDEX(pk_scheduler_job_queue))
                    WHERE q.job_id IN (
                    """
                    + String.join(",", Collections.nCopies(exhaustedIds.size(), "?"))
                    + ")");
        bindUuidList(release, exhaustedIds, 1);
        released = release.executeUpdate();
      }

      if (!releaseOwner && !exhaustedIds.isEmpty()) {
        Query defer =
            NativeQueries.create(
                ctx.em(),
                """
                    UPDATE q SET picked_at = ?, updated_at = ?, version = q.version + 1
                    FROM scheduler_job_queue q WITH (FORCESEEK, INDEX(pk_scheduler_job_queue))
                    WHERE q.job_id IN (
                    """
                    + String.join(",", Collections.nCopies(exhaustedIds.size(), "?"))
                    + ")");
        Timestamp now = SqlserverTimestamps.microTimestamp(Instant.now());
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

  private static void bindUuidList(Query query, List<UUID> ids, int index) {
    for (UUID id : ids) {
      query.setParameter(index++, UuidByteArrayConverter.toBytes(id));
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
