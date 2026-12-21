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

import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.PICKED_BY;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.ExhaustedOrphan;
import run.ratchet.store.spi.OrphanRecovery;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.sql.SqlJobDeletes;
import run.ratchet.store.sql.SqlOrphanMaintenance;
import run.ratchet.store.sql.SqlOrphanRecovery;

final class MysqlJobDeleteOperations implements SqlJobCrudOperations.Deletes {

  private final MysqlStoreContext ctx;
  private final MysqlBusinessKeyReservations reservations;
  private final SqlJobDeletes deletes;

  MysqlJobDeleteOperations(MysqlStoreContext ctx, MysqlBusinessKeyReservations reservations) {
    this.ctx = ctx;
    this.reservations = reservations;
    deletes = new SqlJobDeletes(ctx, SqlDialectCodec.MYSQL, reservations);
  }

  @Override
  public void delete(UUID id) {
    try {
      deletes.delete(id);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete job", e);
    }
  }

  @Override
  public int deleteJobsByIds(List<UUID> ids) {
    try {
      if (ids.isEmpty()) {
        return 0;
      }
      return deletes.deleteJobsByIds(ids);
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
      return deletes.deleteTerminalJobsByIds(ids);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete terminal jobs by ids", e);
    }
  }

  @Override
  public int deleteDlqOlderThan(Instant cutoff) {
    try {
      return deletes.deleteDlqOlderThan(Timestamp.from(cutoff));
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
    return SqlOrphanMaintenance.findCompletionSnapshot(
        ctx, SqlDialectCodec.MYSQL, jobId, MysqlJobRowMapper::uuidOrNull);
  }

  @Override
  public int closeStaleExecutions(Instant cutoff, int limit) {
    String sql =
        """
        UPDATE scheduler_job_execution e
        SET status = 'FAILED', ended_at = NOW(3), error_message = ?
        WHERE e.status = 'RUNNING' AND e.cancel_accepted_at IS NULL AND e.started_at < ?
            AND NOT EXISTS (SELECT 1 FROM scheduler_job_queue q
              WHERE q.job_id = e.job_id AND (q.status = 'RUNNING' OR q.updated_at >= ?))
            AND NOT EXISTS (SELECT 1 FROM scheduler_job j
              WHERE j.job_id = e.job_id AND j.terminated_at >= ?)
        ORDER BY e.started_at LIMIT ?
        """;
    return SqlOrphanMaintenance.closeStaleExecutions(
        ctx, SqlDialectCodec.MYSQL, sql, Timestamp::from, cutoff, limit);
  }

  @Override
  public OrphanRecovery resetOrphanJobsBefore(Instant cutoff, int maxCrashRedeliveries, int limit) {
    if (limit <= 0) {
      return OrphanRecovery.none();
    }
    // MariaDB keeps the subquery's answer for each picked_by value and ignores trailing spaces
    // when it looks one up. The job_id condition is always true. It makes the row part of the
    // lookup, so owners that differ in trailing spaces do not share an answer.
    String predicate =
        """
        status = 'RUNNING'
            AND NOT EXISTS (
              SELECT 1 FROM scheduler_node n
              WHERE n.node_id = scheduler_job_queue.picked_by
                AND OCTET_LENGTH(n.node_id) = OCTET_LENGTH(scheduler_job_queue.picked_by)
                AND scheduler_job_queue.job_id IS NOT NULL
                AND n.heartbeat_ts >= ?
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
    var owner = SqlDialectCodec.MYSQL.exactTextKey(PICKED_BY, nodeId);
    return recoverOrphans(
        "status = 'RUNNING' AND " + owner.sql(),
        owner.parameters(),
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
      List<UUID> ids = SqlOrphanRecovery.candidateIds(candidateRows, MysqlJobRowMapper::uuidOrNull);
      int count = 0;
      int released = 0;
      String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
      String ownerLive =
          liveSince != null
              ? """
              EXISTS (
                SELECT 1 FROM scheduler_node n FORCE INDEX (PRIMARY)
                WHERE n.node_id = scheduler_job_queue.picked_by
                  AND OCTET_LENGTH(n.node_id) = OCTET_LENGTH(scheduler_job_queue.picked_by)
                  AND scheduler_job_queue.job_id IS NOT NULL
                  AND n.heartbeat_ts >= ?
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
      var claims =
          SqlOrphanRecovery.classifyCurrentRows(
              lockedRows, maxCrashRedeliveries, MysqlJobRowMapper::uuidOrNull);
      List<UUID> confirmed = claims.confirmed();
      List<UUID> resettable = claims.resettable();
      List<UUID> exhaustedIds = claims.exhaustedIds();
      List<ExhaustedOrphan> exhausted = claims.exhausted();
      if (confirmed.isEmpty()) {
        return new OrphanRecovery(candidateRows.size(), 0, 0, List.of());
      }
      SqlOrphanRecovery.closeConfirmedExecutions(
          ctx,
          """
          UPDATE scheduler_job_execution
          SET status = 'FAILED', ended_at = NOW(3), error_message = ?
          WHERE status = 'RUNNING' AND cancel_accepted_at IS NULL AND job_id IN (
          """
              + String.join(",", Collections.nCopies(confirmed.size(), "?"))
              + ")",
          confirmed,
          UuidByteArrayConverter::toBytes);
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
      SqlOrphanRecovery.sortExhausted(exhausted, ids);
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
