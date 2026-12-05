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

import static run.ratchet.store.entity.JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE;
import static run.ratchet.store.entity.JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE;
import static run.ratchet.store.postgresql.PostgresqlBusinessKeyReservations.DELETE_RESERVATIONS_CHUNK_SIZE;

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
import run.ratchet.store.util.RowValues;

final class PostgresqlJobDeleteOperations implements SqlJobCrudOperations.Deletes {

  private final PostgresqlStoreContext ctx;
  private final PostgresqlBusinessKeyReservations reservations;

  PostgresqlJobDeleteOperations(
      PostgresqlStoreContext ctx, PostgresqlBusinessKeyReservations reservations) {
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
      // language=PostgreSQL
      String sql = "DELETE FROM scheduler_job WHERE job_id = ?";
      NativeQueries.create(ctx.em(), sql).setParameter(1, id).executeUpdate();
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
                    + " WHERE job_id IN ("
                    + placeholders
                    + ") ORDER BY job_id FOR UPDATE");
        int parameter = 1;
        for (UUID id : chunk) query.setParameter(parameter++, id);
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
        bindUuidParameters(jobDelete, chunk);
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
      // language=PostgreSQL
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
      // language=PostgreSQL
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
          .setParameter(1, Timestamp.from(cutoff))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete dlq older than cutoff", e);
    }
  }

  private static void bindUuidParameters(Query query, List<UUID> ids) {
    int parameter = 1;
    for (UUID id : ids) {
      query.setParameter(parameter++, id);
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
    List<?> rows = NativeQueries.create(ctx.em(), sql).setParameter(1, jobId).getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    Object[] row = (Object[]) rows.get(0);
    JobEntity snapshot = new JobEntity();
    snapshot.setId(jobId);
    snapshot.setStatus(JobStatus.RUNNING);
    snapshot.setJobType(JobExecutionType.valueOf(row[0].toString()));
    snapshot.setDependsOn(PostgresqlJobRowMapper.uuidOrNull(row[1]));
    snapshot.setClaimSeq(((Number) row[2]).longValue());
    snapshot.setPickedBy(row[3] == null ? null : row[3].toString());
    snapshot.setAttempts(((Number) row[4]).intValue());
    snapshot.setMaxRetries(((Number) row[5]).intValue());
    snapshot.setPriority(RowValues.safeJobPriority(((Number) row[6]).intValue()));
    snapshot.setBusinessKey(RowValues.stringOrNull(row[7]));
    snapshot.setRecurringMasterId(PostgresqlJobRowMapper.uuidOrNull(row[8]));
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
          SET status = 'FAILED', ended_at = statement_timestamp(), error_message = ?
          WHERE status = 'RUNNING' AND id IN (
            SELECT e.id FROM scheduler_job_execution e
            WHERE e.status = 'RUNNING' AND e.started_at < ?
              AND NOT EXISTS (SELECT 1 FROM scheduler_job_queue q
                WHERE q.job_id = e.job_id AND (q.status = 'RUNNING' OR q.updated_at >= ?))
              AND NOT EXISTS (SELECT 1 FROM scheduler_job j
                WHERE j.job_id = e.job_id AND j.terminated_at >= ?)
            ORDER BY e.started_at LIMIT ?
          )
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
        WHERE status = 'RUNNING'
            AND NOT EXISTS (
              SELECT 1 FROM scheduler_node n
              WHERE n.node_id = scheduler_job_queue.picked_by
                AND n.heartbeat_ts >= ?
            )
            AND picked_at < ?
        """;
    Timestamp cutoffTimestamp = Timestamp.from(cutoff);
    return recoverOrphans(
        predicate, List.of(cutoffTimestamp, cutoffTimestamp), maxCrashRedeliveries, limit, false);
  }

  @Override
  public OrphanRecovery resetOrphanJobsForNode(String nodeId, int maxCrashRedeliveries, int limit) {
    if (limit <= 0) {
      return OrphanRecovery.none();
    }
    return recoverOrphans(
        "WHERE status = 'RUNNING' AND picked_by = ?",
        List.of(nodeId),
        maxCrashRedeliveries,
        limit,
        true);
  }

  private OrphanRecovery recoverOrphans(
      String predicate,
      List<?> parameters,
      int maxCrashRedeliveries,
      int limit,
      boolean releaseOwner) {
    try {
      Query candidates =
          NativeQueries.create(
              ctx.em(),
              "SELECT job_id FROM scheduler_job_queue "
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
        ids.add(PostgresqlJobRowMapper.uuidOrNull(row));
      }
      Query lock =
          NativeQueries.create(
              ctx.em(),
              "SELECT job_id FROM scheduler_job_queue WHERE status = 'RUNNING' AND "
                  + jobIdsFilter(ids.size())
                  + " ORDER BY job_id FOR UPDATE");
      bindPredicate(lock, ids, 1);
      List<?> lockedRows = lock.getResultList();
      if (lockedRows.isEmpty()) {
        ctx.em().clear();
        return new OrphanRecovery(candidateRows.size(), 0, 0, List.of());
      }

      // Confirm eligibility after acquiring the queue locks in the same order as terminal
      // writes. Use that locked set for both writes even if a heartbeat commits afterward.
      Query confirm =
          NativeQueries.create(
              ctx.em(),
              "SELECT job_id FROM scheduler_job_queue "
                  + predicate
                  + " AND "
                  + jobIdsFilter(lockedRows.size()));
      bindPredicate(confirm, parameters, 1);
      List<UUID> lockedIds = lockedRows.stream().map(PostgresqlJobRowMapper::uuidOrNull).toList();
      bindPredicate(confirm, lockedIds, parameters.size() + 1);
      List<?> confirmedRows = confirm.getResultList();
      if (confirmedRows.isEmpty()) {
        ctx.em().clear();
        return new OrphanRecovery(candidateRows.size(), 0, 0, List.of());
      }
      List<UUID> confirmedIds =
          confirmedRows.stream().map(PostgresqlJobRowMapper::uuidOrNull).toList();
      String confirmedFilter = jobIdsFilter(confirmedIds.size());
      String restricted = "WHERE status = 'RUNNING' AND " + confirmedFilter;
      Query close =
          NativeQueries.create(
              ctx.em(),
              """
              UPDATE scheduler_job_execution
              SET status = 'FAILED', ended_at = statement_timestamp(), error_message = ?
              WHERE status = 'RUNNING' AND
              """
                  + confirmedFilter);
      close.setParameter(1, ORPHAN_RECOVERY_ERROR_MESSAGE);
      bindPredicate(close, confirmedIds, 2);
      close.executeUpdate();
      Query reset =
          NativeQueries.create(
              ctx.em(),
              """
              UPDATE scheduler_job_queue
              SET status = 'PENDING', picked_by = NULL, picked_at = NULL,
                  crash_count = crash_count + 1, updated_at = statement_timestamp(),
                  version = version + 1
              """
                  + restricted
                  + " AND crash_count < ?");
      bindRecovery(reset, confirmedIds, maxCrashRedeliveries);
      int count = reset.executeUpdate();
      int released = 0;
      List<ExhaustedOrphan> exhausted = new ArrayList<>();
      if (releaseOwner) {
        Query release =
            NativeQueries.create(
                ctx.em(),
                "UPDATE scheduler_job_queue SET picked_by = NULL, version = version + 1 "
                    + restricted
                    + " AND crash_count >= ?");
        bindRecovery(release, confirmedIds, maxCrashRedeliveries);
        released = release.executeUpdate();
      } else {
        Query defer =
            NativeQueries.create(
                ctx.em(),
                "UPDATE scheduler_job_queue SET picked_at = ?, updated_at = ?,"
                    + " version = version + 1 "
                    + restricted
                    + " AND crash_count >= ? RETURNING job_id, claim_seq, crash_count,"
                    + " picked_by");
        Timestamp now = Timestamp.from(Instant.now());
        defer.setParameter(1, now);
        defer.setParameter(2, now);
        bindPredicate(defer, confirmedIds, 3);
        defer.setParameter(confirmedIds.size() + 3, maxCrashRedeliveries);
        List<?> deferredRows =
            NativeQueries.prepareReturning(ctx.em(), defer, "scheduler_job_queue").getResultList();
        for (Object result : deferredRows) {
          Object[] row = (Object[]) result;
          exhausted.add(
              new ExhaustedOrphan(
                  PostgresqlJobRowMapper.uuidOrNull(row[0]),
                  ((Number) row[1]).longValue(),
                  ((Number) row[2]).intValue(),
                  row[3] == null ? null : row[3].toString()));
        }
      }
      exhausted.sort(Comparator.comparingInt(row -> ids.indexOf(row.jobId())));
      ctx.em().clear();
      return new OrphanRecovery(candidateRows.size(), count, released, List.copyOf(exhausted));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("recover orphan jobs", e);
    }
  }

  private static String jobIdsFilter(int size) {
    return "job_id IN (" + String.join(",", Collections.nCopies(size, "?")) + ")";
  }

  private static void bindRecovery(Query query, List<?> parameters, int maxCrashRedeliveries) {
    bindPredicate(query, parameters, 1);
    query.setParameter(parameters.size() + 1, maxCrashRedeliveries);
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
