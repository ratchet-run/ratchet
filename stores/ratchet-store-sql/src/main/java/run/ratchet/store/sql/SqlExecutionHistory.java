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
package run.ratchet.store.sql;

import jakarta.persistence.FlushModeType;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.KeyRule;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobLogEntity.LogLevel;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.internal.ManagedEntities;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ClaimExecutionAuditStore.SucceededExecution;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.util.RowValues;

/** Shared JPA operations for job executions and logs within the caller's transaction. */
public final class SqlExecutionHistory {
  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;

  public SqlExecutionHistory(AbstractSqlStoreContext ctx, SqlDialectCodec codec) {
    this.ctx = ctx;
    this.codec = codec;
  }

  public JobExecutionEntity saveExecution(JobExecutionEntity execution) {
    try {
      UUID id = execution.getId();
      if (id == null) {
        execution.setId(UuidV7Factory.create());
        return insertExecution(execution);
      }
      var rows =
          NativeQueries.create(
                  ctx.em(),
                  codec.lockSql("scheduler_job_execution", "id", "claim_seq, cancel_accepted_at"))
              .setFlushMode(FlushModeType.COMMIT)
              .setParameter(1, codec.uuid(id))
              .getResultList();
      var row = rows.isEmpty() ? null : (Object[]) rows.get(0);
      if (row != null && row[0] == null) {
        NativeQueries.create(
                ctx.em(),
                """
                UPDATE scheduler_job_execution
                SET attempt = ?, node_id = ?, started_at = ?, ended_at = ?, status = ?,
                    error_message = ?, error_class = ?, duration_ms = ?
                WHERE id = ?
                """)
            .setFlushMode(FlushModeType.COMMIT)
            .setParameter(1, execution.getAttempt())
            .setParameter(2, execution.getNodeId())
            .setParameter(3, timestampOrNull(execution.getStartedAt()))
            .setParameter(4, timestampOrNull(execution.getEndedAt()))
            .setParameter(5, execution.getStatus().name())
            .setParameter(6, execution.getErrorMessage())
            .setParameter(7, execution.getErrorClass())
            .setParameter(8, execution.getDurationMs())
            .setParameter(9, codec.uuid(id))
            .executeUpdate();
        // A managed input stays managed, as with merge. The refresh also clears its dirty state.
        JobExecutionEntity managed =
            ManagedEntities.refreshManaged(ctx.em(), JobExecutionEntity.class, id);
        return managed != null ? managed : execution;
      }
      if (ctx.em().contains(execution)) ctx.em().detach(execution);
      if (row == null) return insertExecution(execution);
      boolean cancelAccepted = row[1] != null;
      if (!cancelAccepted) {
        NativeQueries.create(
                ctx.em(),
                """
                UPDATE scheduler_job_execution
                SET status = ?, ended_at = ?, duration_ms = ?, error_class = ?, error_message = ?
                WHERE id = ?
                """)
            .setFlushMode(FlushModeType.COMMIT)
            .setParameter(1, execution.getStatus().name())
            .setParameter(2, timestampOrNull(execution.getEndedAt()))
            .setParameter(3, execution.getDurationMs())
            .setParameter(4, execution.getErrorClass())
            .setParameter(5, execution.getErrorMessage())
            .setParameter(6, codec.uuid(id))
            .executeUpdate();
      }
      var stored = ctx.em().find(JobExecutionEntity.class, id);
      ctx.em().refresh(stored);
      return stored;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("save execution", e);
    }
  }

  private JobExecutionEntity insertExecution(JobExecutionEntity execution) {
    NativeQueries.create(
            ctx.em(),
            """
            INSERT INTO scheduler_job_execution
              (id, job_id, attempt, node_id, started_at, ended_at, status, error_message,
               error_class, duration_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """)
        .setFlushMode(FlushModeType.COMMIT)
        .setParameter(1, codec.uuid(execution.getId()))
        .setParameter(2, codec.uuid(execution.getJobId()))
        .setParameter(3, execution.getAttempt())
        .setParameter(4, execution.getNodeId())
        .setParameter(5, timestampOrNull(execution.getStartedAt()))
        .setParameter(6, timestampOrNull(execution.getEndedAt()))
        .setParameter(7, execution.getStatus().name())
        .setParameter(8, execution.getErrorMessage())
        .setParameter(9, execution.getErrorClass())
        .setParameter(10, execution.getDurationMs())
        .executeUpdate();
    return execution;
  }

  private static Timestamp timestampOrNull(Instant instant) {
    return instant == null ? null : Timestamp.from(instant);
  }

  public boolean beginClaimExecution(
      UUID executionId, UUID jobId, long claimSeq, String nodeId, int attempt, Instant startedAt) {
    if (claimSeq <= 0) return false;
    try {
      var owner =
          NativeQueries.create(
                  ctx.em(),
                  codec.lockSqlWhere(
                      "scheduler_job_queue",
                      "job_id = ? AND status = 'RUNNING' AND claim_seq = ? AND picked_by = ?",
                      "picked_by"))
              .setParameter(1, codec.uuid(jobId))
              .setParameter(2, claimSeq)
              .setParameter(3, nodeId)
              .getResultList();
      // Some SQL collations ignore trailing spaces even on binary-collated columns.
      if (owner.isEmpty() || !nodeId.equals(owner.get(0))) return false;
      if (codec != SqlDialectCodec.MYSQL) {
        var existing = lockClaimExecution(jobId, claimSeq);
        if (existing.isPresent()) return matchesExecution(existing.get(), executionId, nodeId);
      }
      // On MySQL a locking read for an absent row would take a gap lock before the insert.
      // Its unique claim key lets the upsert resolve both claim and execution ID conflicts.
      Object storedId = codec.uuid(executionId);
      var insert =
          NativeQueries.create(ctx.em(), codec.claimExecutionInsertSql())
              .setParameter(1, storedId)
              .setParameter(2, codec.uuid(jobId))
              .setParameter(3, claimSeq)
              .setParameter(4, nodeId)
              .setParameter(5, attempt)
              .setParameter(6, Timestamp.from(startedAt));
      if (codec == SqlDialectCodec.SQLSERVER) insert.setParameter(7, storedId);
      int inserted = insert.executeUpdate();
      if (codec != SqlDialectCodec.MYSQL) return inserted == 1;
      // The no-op upsert count depends on CLIENT_FOUND_ROWS. A locking read sees the recorded
      // identity even when an enclosing transaction established an older repeatable-read snapshot.
      return lockClaimExecution(jobId, claimSeq)
          .filter(recorded -> matchesExecution(recorded, executionId, nodeId))
          .isPresent();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("begin claim execution", e);
    }
  }

  private Optional<Object[]> lockClaimExecution(UUID jobId, long claimSeq) {
    var rows =
        NativeQueries.create(ctx.em(), codec.lockClaimExecutionSql())
            .setParameter(1, codec.uuid(jobId))
            .setParameter(2, claimSeq)
            .getResultList();
    return rows.isEmpty() ? Optional.empty() : Optional.of((Object[]) rows.get(0));
  }

  private static boolean matchesExecution(Object[] recorded, UUID executionId, String nodeId) {
    return executionId.equals(RowValues.uuidOrNull(recorded[0])) && nodeId.equals(recorded[1]);
  }

  public boolean hasClaimAfter(UUID jobId, long claimSeq) {
    if (claimSeq <= 0) return false;
    try {
      return !NativeQueries.create(
              ctx.em(),
              """
              SELECT 1 FROM scheduler_job j
              LEFT JOIN scheduler_job_queue q ON q.job_id = j.job_id
              WHERE j.job_id = ?
                AND (q.claim_seq > ? OR j.claim_seq > ? OR j.canceled_claim_seq > ?
                  OR EXISTS (
                    SELECT 1 FROM scheduler_job_execution e
                    WHERE e.job_id = j.job_id AND e.claim_seq > ?
                  ))
              """)
          .setParameter(1, codec.uuid(jobId))
          .setParameter(2, claimSeq)
          .setParameter(3, claimSeq)
          .setParameter(4, claimSeq)
          .setParameter(5, claimSeq)
          .getResultList()
          .isEmpty();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("check for a newer claim", e);
    }
  }

  public boolean finishFailedExecution(FailedExecution execution, long claimSeq) {
    if (claimSeq <= 0) return false;
    try {
      var failed = execution.toEntity();
      int updated =
          NativeQueries.create(
                  ctx.em(),
                  """
                  UPDATE scheduler_job_execution
                  SET status = 'FAILED', ended_at = ?, duration_ms = ?,
                      error_class = ?, error_message = ?
                  WHERE id = ? AND job_id = ? AND claim_seq = ?
                      AND status = 'RUNNING' AND cancel_accepted_at IS NULL
                  """)
              .setFlushMode(FlushModeType.COMMIT)
              .setParameter(1, Timestamp.from(execution.endedAt()))
              .setParameter(2, Math.max(0, failed.getDurationMs()))
              .setParameter(3, failed.getErrorClass())
              .setParameter(4, failed.getErrorMessage())
              .setParameter(5, codec.uuid(execution.id()))
              .setParameter(6, codec.uuid(execution.jobId()))
              .setParameter(7, claimSeq)
              .executeUpdate();
      if (updated != 0) {
        ctx.em().detach(ctx.em().getReference(JobExecutionEntity.class, execution.id()));
      }
      return updated == 1;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("finish failed execution", e);
    }
  }

  public boolean finishSucceededExecution(SucceededExecution execution, long claimSeq) {
    if (claimSeq <= 0) return false;
    try {
      int updated =
          NativeQueries.create(
                  ctx.em(),
                  """
                  UPDATE scheduler_job_execution
                  SET status = 'SUCCEEDED', ended_at = ?, duration_ms = ?
                  WHERE id = ? AND job_id = ? AND claim_seq = ?
                      AND status = 'RUNNING' AND cancel_accepted_at IS NULL
                  """)
              .setFlushMode(FlushModeType.COMMIT)
              .setParameter(1, Timestamp.from(execution.endedAt()))
              .setParameter(2, execution.durationMs())
              .setParameter(3, codec.uuid(execution.id()))
              .setParameter(4, codec.uuid(execution.jobId()))
              .setParameter(5, claimSeq)
              .executeUpdate();
      if (updated != 0) {
        ctx.em().detach(ctx.em().getReference(JobExecutionEntity.class, execution.id()));
      }
      return updated == 1;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("finish succeeded execution", e);
    }
  }

  /** Called after a winning terminal write, with the exact queue claim already locked. */
  public static void acceptCancellation(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      UUID jobId,
      long claimSeq,
      String nodeId) {
    if (claimSeq <= 0 || nodeId == null) return;
    int marked =
        NativeQueries.create(
                ctx.em(),
                """
                UPDATE scheduler_job_execution
                SET cancel_accepted_at = (
                    SELECT terminated_at FROM scheduler_job WHERE job_id = ?
                )
                WHERE job_id = ? AND claim_seq = ? AND node_id = ?
                    AND status = 'RUNNING' AND cancel_accepted_at IS NULL
                """)
            .setParameter(1, codec.uuid(jobId))
            .setParameter(2, codec.uuid(jobId))
            .setParameter(3, claimSeq)
            .setParameter(4, nodeId)
            .executeUpdate();
    if (marked > 1) {
      throw new IllegalStateException("Multiple executions for the canceled claim of job " + jobId);
    }
  }

  public boolean finishCanceledExecution(
      UUID executionId, UUID jobId, long claimSeq, Instant endedAt) {
    if (claimSeq <= 0) return false;
    try {
      return finishCanceled(executionId, jobId, claimSeq, endedAt) != null;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("finish canceled execution", e);
    }
  }

  /** Returns the previous status on an exact accepted match. */
  private ExecutionStatus finishCanceled(
      UUID executionId, UUID jobId, long claimSeq, Instant endedAt) {
    var rows =
        NativeQueries.create(
                ctx.em(),
                codec.lockSqlWhere(
                    "scheduler_job_execution",
                    "id = ? AND job_id = ? AND claim_seq = ? AND cancel_accepted_at IS NOT NULL",
                    "status, started_at"))
            .setFlushMode(FlushModeType.COMMIT)
            .setParameter(1, codec.uuid(executionId))
            .setParameter(2, codec.uuid(jobId))
            .setParameter(3, claimSeq)
            .getResultList();
    if (rows.isEmpty()) return null;
    var stored = (Object[]) rows.get(0);
    var status = ExecutionStatus.valueOf(stored[0].toString());
    if (status != ExecutionStatus.RUNNING) {
      return status == ExecutionStatus.CANCELED ? status : null;
    }

    var canceled = new JobExecutionEntity();
    canceled.setStartedAt(RowValues.instantOrNull(stored[1]));
    canceled.markCanceled(endedAt);
    int updated =
        NativeQueries.create(
                ctx.em(),
                """
                UPDATE scheduler_job_execution
                SET status = 'CANCELED', ended_at = ?, duration_ms = ?,
                    error_message = ?, error_class = NULL
                WHERE id = ? AND job_id = ? AND claim_seq = ?
                    AND status = 'RUNNING' AND cancel_accepted_at IS NOT NULL
                """)
            // The stale sweep preserves the caller's existing COMMIT flush policy.
            .setFlushMode(FlushModeType.COMMIT)
            .setParameter(1, Timestamp.from(endedAt))
            .setParameter(2, Math.max(0, canceled.getDurationMs()))
            .setParameter(3, canceled.getErrorMessage())
            .setParameter(4, codec.uuid(executionId))
            .setParameter(5, codec.uuid(jobId))
            .setParameter(6, claimSeq)
            .executeUpdate();
    if (updated != 1) {
      throw new IllegalStateException("Lost locked canceled execution " + executionId);
    }
    // Detach only this row so the persistence context cannot flush over the accepted outcome.
    ctx.em().detach(ctx.em().getReference(JobExecutionEntity.class, executionId));
    return status;
  }

  public int closeCanceledExecutionsForNode(String nodeId, Instant endedAt, int limit) {
    if (limit <= 0 || !nodeId.equals(KeyRule.NODE_ID.normalizeOptionalForLookup(nodeId))) return 0;
    try {
      String sql =
          """
          SELECT e.id, e.job_id, e.claim_seq
          FROM scheduler_job_execution e
          WHERE e.node_id = ? AND e.status = 'RUNNING'
            AND e.claim_seq > 0 AND e.cancel_accepted_at IS NOT NULL
          ORDER BY e.id
          """
              + codec.limitOffsetClause(limit, 0);
      var rows = NativeQueries.create(ctx.em(), sql).setParameter(1, nodeId).getResultList();
      int closed = 0;
      for (Object value : rows) {
        if (finishRecovered((Object[]) value, endedAt)) closed++;
      }
      if (closed == 0 && !rows.isEmpty()) {
        throw new RatchetTransientStoreException(
            "Canceled execution recovery page changed for " + nodeId);
      }
      return closed;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("close canceled executions for node", e);
    }
  }

  int closeAbandonedCanceledExecutions(Instant cutoff, Instant endedAt, int limit) {
    var bound = new ExclusiveMicrosecondCutoff(cutoff);
    String sql =
        """
        SELECT e.id, e.job_id, e.claim_seq, e.node_id
        FROM scheduler_job_execution e
        WHERE e.status = 'RUNNING' AND e.claim_seq > 0 AND e.cancel_accepted_at %s ?
          AND NOT EXISTS (SELECT 1 FROM scheduler_node n
              WHERE n.node_id = e.node_id AND n.heartbeat_ts %s ?)
        ORDER BY e.node_id, e.id
        """
                .formatted(bound.operator(), bound.operator().equals("<") ? ">=" : ">")
            + codec.limitOffsetClause(limit, 0);
    var rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, bound.timestamp())
            .setParameter(2, bound.timestamp())
            .getResultList();
    int closed = 0;
    for (Object value : rows) {
      Object[] row = (Object[]) value;
      if (lockAbandonedOwner((String) row[3], cutoff) && finishRecovered(row, endedAt)) closed++;
    }
    return closed;
  }

  private boolean lockAbandonedOwner(String nodeId, Instant cutoff) {
    // Recheck the current row under lock. A new runtime using an absent ID recovers that old
    // ID's accepted cancellations before it claims any jobs.
    var rows =
        NativeQueries.create(ctx.em(), codec.lockSql("scheduler_node", "node_id", "heartbeat_ts"))
            .setParameter(1, nodeId)
            .getResultList();
    return rows.isEmpty() || RowValues.instantOrNull(rows.get(0)).isBefore(cutoff);
  }

  private boolean finishRecovered(Object[] row, Instant endedAt) {
    return finishCanceled(
            RowValues.uuidOrNull(row[0]),
            RowValues.uuidOrNull(row[1]),
            ((Number) row[2]).longValue(),
            endedAt)
        == ExecutionStatus.RUNNING;
  }

  public List<JobExecutionEntity> findExecutionsByJobId(UUID jobId, int limit, int offset) {
    if (limit == 0) {
      return List.of();
    }
    // language=JPAQL
    String jpql = "SELECT e FROM JobExecutionEntity e WHERE e.jobId = :jid ORDER BY e.attempt ASC";
    return ctx.em()
        .createQuery(jpql, JobExecutionEntity.class)
        .setParameter("jid", jobId)
        .setFirstResult(offset)
        .setMaxResults(limit)
        .getResultList();
  }

  public Optional<JobExecutionEntity> findLatestExecution(UUID jobId) {
    // language=JPAQL
    String jpql = "SELECT e FROM JobExecutionEntity e WHERE e.jobId = :jid ORDER BY e.attempt DESC";
    List<JobExecutionEntity> results =
        ctx.em()
            .createQuery(jpql, JobExecutionEntity.class)
            .setParameter("jid", jobId)
            .setMaxResults(1)
            .getResultList();
    return results.isEmpty() ? Optional.empty() : Optional.of(results.get(0));
  }

  public int countExecutionAttempts(UUID jobId) {
    // language=JPAQL
    String jpql = "SELECT COUNT(e) FROM JobExecutionEntity e WHERE e.jobId = :jid";
    return ctx.em()
        .createQuery(jpql, Long.class)
        .setParameter("jid", jobId)
        .getSingleResult()
        .intValue();
  }

  public int appendLogs(List<JobLogEntity> logs) {
    var ids = logs.stream().map(JobLogEntity::getJobId).distinct().toList();
    var owners = new HashMap<UUID, Boolean>();
    int page = SqlBusinessKeyReservations.OWNER_PAGE_SIZE;
    for (int start = 0; start < ids.size(); start += page) {
      var chunk = ids.subList(start, Math.min(start + page, ids.size()));
      for (Object result :
          selectIds(
              "SELECT job_id, encrypted_payload FROM scheduler_job WHERE job_id IN (%s)", chunk)) {
        Object[] row = (Object[]) result;
        owners.put(RowValues.uuidOrNull(row[0]), RowValues.booleanOrFalse(row[1]));
      }
    }

    // A lost commit reply can leave the caller with ids for lines already saved.
    var retries =
        logs.stream().map(JobLogEntity::getId).filter(Objects::nonNull).distinct().toList();
    var stored = new HashMap<UUID, UUID>();
    for (int start = 0; start < retries.size(); start += page) {
      var chunk = retries.subList(start, Math.min(start + page, retries.size()));
      for (Object result :
          selectIds("SELECT log_id, job_id FROM scheduler_job_log WHERE log_id IN (%s)", chunk)) {
        Object[] row = (Object[]) result;
        stored.put(RowValues.uuidOrNull(row[0]), RowValues.uuidOrNull(row[1]));
      }
    }
    var live = logs.stream().filter(log -> owners.containsKey(log.getJobId())).toList();
    var rows =
        live.stream()
            .filter(log -> !log.getJobId().equals(stored.get(log.getId())))
            .map(log -> log.forStorage(owners.get(log.getJobId())))
            // Job deletes lock in id order. On Oracle the insert itself waits for a deleted job.
            .sorted(Comparator.comparing(row -> row.getJobId().toString()))
            .toList();
    int saved = live.size() - rows.size();
    if (rows.isEmpty()) return saved;

    if (codec != SqlDialectCodec.ORACLE) {
      var ordered = rows.stream().map(JobLogEntity::getJobId).distinct().toList();
      var locked = new HashSet<UUID>();
      for (int start = 0; start < ordered.size(); start += page) {
        var chunk = ordered.subList(start, Math.min(start + page, ordered.size()));
        for (Object id : selectIds(appendLockSql(), chunk)) locked.add(RowValues.uuidOrNull(id));
      }
      rows = rows.stream().filter(row -> locked.contains(row.getJobId())).toList();
    }
    // Ten columns per row. Respect Oracle's INSERT ALL and SQL Server's parameter limits.
    for (int start = 0; start < rows.size(); ) {
      int end = Math.min(start + 90, rows.size());
      if (codec == SqlDialectCodec.ORACLE) {
        // Use a single INSERT for large CLOB binds and for EMPTY_CLOB().
        for (int i = start; i < end; i++) {
          var row = rows.get(i);
          if (row.getMessage().isEmpty()
              || row.getMessage().length() > 8000
              || (row.getMdcJson() != null && row.getMdcJson().length() > 8000)) {
            end = Math.max(start + 1, i);
            break;
          }
        }
      }
      insertLogs(rows.subList(start, end));
      start = end;
    }
    return saved + rows.size();
  }

  private List<?> selectIds(String sql, List<UUID> ids) {
    var query =
        NativeQueries.create(
            ctx.em(), sql.formatted(String.join(",", Collections.nCopies(ids.size(), "?"))));
    int index = 1;
    for (UUID id : ids) query.setParameter(index++, codec.uuid(id));
    return query.getResultList();
  }

  private String appendLockSql() {
    return switch (codec) {
      case POSTGRESQL ->
          """
          SELECT job_id FROM scheduler_job WHERE job_id IN (%s)
          ORDER BY job_id FOR KEY SHARE
          """;
      case MYSQL ->
          """
          SELECT job_id FROM scheduler_job FORCE INDEX (PRIMARY) WHERE job_id IN (%s)
          ORDER BY job_id LOCK IN SHARE MODE
          """;
      case SQLSERVER ->
          """
          SELECT job_id FROM scheduler_job WITH (REPEATABLEREAD, ROWLOCK)
          WHERE job_id IN (%s) ORDER BY job_id
          """;
      case ORACLE -> throw new IllegalStateException("Oracle uses the foreign key");
    };
  }

  private String logLevelColumn() {
    return codec == SqlDialectCodec.ORACLE ? "\"level\"" : "level";
  }

  private void insertLogs(List<JobLogEntity> rows) {
    String target =
        """
        INTO scheduler_job_log (log_id,job_id,ts,%s,message,mdc,
          encrypted_message,message_key_id,encrypted_mdc,mdc_key_id) VALUES
        """
            .formatted(logLevelColumn());
    boolean empty = codec == SqlDialectCodec.ORACLE && rows.get(0).getMessage().isEmpty();
    String values = empty ? "(?,?,?,?,EMPTY_CLOB(),?,?,?,?,?)" : "(?,?,?,?,?,?,?,?,?,?)";
    String sql =
        codec == SqlDialectCodec.ORACLE && rows.size() > 1
            ? "INSERT ALL " + (target + values + " ").repeat(rows.size()) + " SELECT 1 FROM dual"
            : "INSERT " + target + String.join(",", Collections.nCopies(rows.size(), values));
    var query = NativeQueries.create(ctx.em(), sql);
    int index = 1;
    for (var row : rows) {
      query
          .setParameter(index++, codec.uuid(row.getId()))
          .setParameter(index++, codec.uuid(row.getJobId()))
          .setParameter(index++, timestampOrNull(row.getTs()))
          .setParameter(index++, row.getLevel().name());
      if (!empty) query.setParameter(index++, row.getMessage());
      query
          .setParameter(index++, row.getMdcJson())
          .setParameter(index++, row.isEncryptedMessage())
          .setParameter(index++, row.getMessageKeyId())
          .setParameter(index++, row.isEncryptedMdc())
          .setParameter(index++, row.getMdcKeyId());
    }
    try {
      query.executeUpdate();
    } catch (RuntimeException failure) {
      if (codec == SqlDialectCodec.ORACLE) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
          if (cause instanceof SQLException error && error.getErrorCode() == 2291) {
            throw new RatchetTransientStoreException("Job deleted during log append", failure);
          }
        }
      }
      throw failure;
    }
  }

  public List<JobLogEntity> findLogsByJobId(UUID jobId, int limit, int offset) {
    if (limit == 0) return List.of();
    if (limit < 0 || offset < 0) throw new IllegalArgumentException("Invalid page bounds");
    String sql =
        """
        SELECT log_id, job_id, ts, %s, message, mdc, encrypted_message, encrypted_mdc
        FROM scheduler_job_log
        WHERE job_id = ?
        ORDER BY ts, log_id%s
        """
            .formatted(logLevelColumn(), codec.limitOffsetClause(limit, offset));
    List<?> rows =
        NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(jobId)).getResultList();
    return rows.stream().map(row -> readLog((Object[]) row)).toList();
  }

  private static JobLogEntity readLog(Object[] row) {
    return JobLogEntity.fromStorage(
        RowValues.uuidOrNull(row[0]),
        RowValues.uuidOrNull(row[1]),
        RowValues.instantOrNull(row[2]),
        LogLevel.valueOf(RowValues.stringOrNull(row[3])),
        RowValues.stringOrNull(row[4]),
        RowValues.stringOrNull(row[5]),
        RowValues.booleanOrFalse(row[6]),
        RowValues.booleanOrFalse(row[7]));
  }

  public int purgeLogsOlderThan(Instant cutoff) {
    var bound = new ExclusiveMicrosecondCutoff(cutoff);
    String sql = "DELETE FROM scheduler_job_log WHERE ts %s ?".formatted(bound.operator());
    return NativeQueries.create(ctx.em(), sql).setParameter(1, bound.timestamp()).executeUpdate();
  }
}
