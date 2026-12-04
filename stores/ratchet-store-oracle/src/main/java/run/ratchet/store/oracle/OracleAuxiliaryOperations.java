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

import jakarta.persistence.NoResultException;
import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Predicate;
import run.ratchet.api.Nullable;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.api.exception.ResourceNotConfiguredException;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.ResourceLimitEntity;
import run.ratchet.store.entity.ResourcePermitEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.ResourceWaiterLease;
import run.ratchet.store.sql.ExclusiveMicrosecondCutoff;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlOperations;
import run.ratchet.store.util.RowValues;
import run.ratchet.store.util.SqlResourcePermitSweep;
import run.ratchet.store.util.WorkflowConditionOrdering;

final class OracleAuxiliaryOperations implements SqlOperations.Auxiliary {

  private static final int PERMIT_CLEANUP_CHUNK_SIZE = 500;

  private final OracleStoreContext ctx;

  OracleAuxiliaryOperations(OracleStoreContext ctx) {
    this.ctx = ctx;
  }

  private static WorkflowConditionEntity mapCondition(Object[] row) {
    WorkflowConditionEntity condition = new WorkflowConditionEntity();
    condition.setId(OracleJobRowMapper.uuidOrNull(row[0]));
    condition.setParentJobId(OracleJobRowMapper.uuidOrNull(row[1]));
    condition.setChildJobId(OracleJobRowMapper.uuidOrNull(row[2]));
    condition.setConditionType(WorkflowCondition.ConditionType.valueOf(row[3].toString()));
    condition.setConditionExpression(RowValues.stringOrNull(row[4]));
    condition.setConditionPriority(((Number) row[5]).intValue());
    condition.setDefinitionOrder(((Number) row[6]).intValue());
    condition.setCreatedAt(RowValues.instantOrNull(row[7]));
    return condition;
  }

  @Override
  public JobExecutionEntity saveExecution(JobExecutionEntity execution) {
    if (execution.getId() == null) {
      ctx.em().persist(execution);
      return execution;
    }
    return ctx.em().merge(execution);
  }

  @Override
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

  @Override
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

  @Override
  public int countExecutionAttempts(UUID jobId) {
    // language=JPAQL
    String jpql = "SELECT COUNT(e) FROM JobExecutionEntity e WHERE e.jobId = :jid";
    return ctx.em()
        .createQuery(jpql, Long.class)
        .setParameter("jid", jobId)
        .getSingleResult()
        .intValue();
  }

  @Override
  public void appendLog(JobLogEntity log) {
    ctx.em().persist(log);
  }

  @Override
  public int purgeLogsOlderThan(Instant cutoff) {
    var bound = new ExclusiveMicrosecondCutoff(cutoff);
    String jpql = "DELETE FROM JobLogEntity l WHERE l.ts " + bound.operator() + " :cutoff";
    return ctx.em().createQuery(jpql).setParameter("cutoff", bound.floor()).executeUpdate();
  }

  @Override
  public WorkflowConditionEntity saveCondition(WorkflowConditionEntity condition) {
    prepareCondition(condition);
    // Oracle cannot bind a value over 32 KB inside a MERGE, so use update-then-insert.
    if (updateCondition(condition) == 0) {
      // language=Oracle
      String insertSql =
          """
          INSERT INTO scheduler_workflow_condition
            (parent_job_id, child_job_id, condition_type, condition_expression,
             condition_priority, definition_order, created_at, id)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          """;
      bindCondition(insertSql, condition).executeUpdate();
    }
    return condition;
  }

  private int updateCondition(WorkflowConditionEntity condition) {
    // language=Oracle
    String sql =
        """
        UPDATE scheduler_workflow_condition
        SET parent_job_id = ?, child_job_id = ?, condition_type = ?, condition_expression = ?,
            condition_priority = ?, definition_order = ?, created_at = ?
        WHERE id = ?
        """;
    return bindCondition(sql, condition).executeUpdate();
  }

  private Query bindCondition(String sql, WorkflowConditionEntity condition) {
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidRawConverter.toBytes(condition.getParentJobId()))
        .setParameter(2, UuidRawConverter.toBytes(condition.getChildJobId()))
        .setParameter(3, condition.getConditionType().name())
        .setParameter(4, condition.getConditionExpression())
        .setParameter(5, condition.getConditionPriority())
        .setParameter(6, condition.getDefinitionOrder())
        .setParameter(7, Timestamp.from(condition.getCreatedAt()))
        .setParameter(8, UuidRawConverter.toBytes(condition.getId()));
  }

  @Override
  public WorkflowConditionEntity findConditionById(UUID id) {
    List<WorkflowConditionEntity> results =
        findConditions(
            "WHERE id = ?",
            List.of(UuidRawConverter.toBytes(id)),
            "ORDER BY condition_priority ASC, definition_order ASC",
            1);
    return results.isEmpty() ? null : results.get(0);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByParentJobId(UUID parentJobId) {
    return findConditions(
        "WHERE parent_job_id = ?",
        List.of(UuidRawConverter.toBytes(parentJobId)),
        "ORDER BY condition_priority ASC, definition_order ASC");
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByChildJobId(UUID childJobId) {
    return findConditions(
        "WHERE child_job_id = ?",
        List.of(UuidRawConverter.toBytes(childJobId)),
        "ORDER BY condition_priority ASC, definition_order ASC");
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByType(
      UUID parentJobId, WorkflowCondition.ConditionType type) {
    return findConditions(
        "WHERE parent_job_id = ? AND condition_type = ?",
        List.of(UuidRawConverter.toBytes(parentJobId), type.name()),
        "ORDER BY condition_priority ASC, definition_order ASC");
  }

  @Override
  public void deleteConditionById(UUID id) {
    NativeQueries.create(ctx.em(), "DELETE FROM scheduler_workflow_condition WHERE id = ?")
        .setParameter(1, UuidRawConverter.toBytes(id))
        .executeUpdate();
  }

  @Override
  public void deleteConditionsByParentJobId(UUID parentJobId) {
    NativeQueries.create(
            ctx.em(), "DELETE FROM scheduler_workflow_condition WHERE parent_job_id = ?")
        .setParameter(1, UuidRawConverter.toBytes(parentJobId))
        .executeUpdate();
  }

  @Override
  public void deleteConditionsByChildJobId(UUID childJobId) {
    NativeQueries.create(
            ctx.em(), "DELETE FROM scheduler_workflow_condition WHERE child_job_id = ?")
        .setParameter(1, UuidRawConverter.toBytes(childJobId))
        .executeUpdate();
  }

  @Override
  public long countConditionsByParentJobId(UUID parentJobId) {
    Object result =
        NativeQueries.create(
                ctx.em(),
                "SELECT COUNT(*) FROM scheduler_workflow_condition WHERE parent_job_id = ?")
            .setParameter(1, UuidRawConverter.toBytes(parentJobId))
            .getSingleResult();
    return ((Number) result).longValue();
  }

  @Override
  public AcquireResult tryAcquirePermit(String resource, UUID jobId, long claimSeq, String nodeId) {
    try {
      // language=Oracle
      String sql =
          """
          SELECT max_concurrent, retry_delay_ms FROM scheduler_resource_limit
          WHERE resource_name = ? FOR UPDATE
          """;
      List<?> limits =
          NativeQueries.create(ctx.em(), sql).setParameter(1, resource).getResultList();
      if (limits.isEmpty()) {
        throw new ResourceNotConfiguredException(resource);
      }
      // READ COMMITTED reads the latest committed claim after the resource lock.
      // language=Oracle
      List<?> claims =
          NativeQueries.create(
                  ctx.em(),
                  """
                  SELECT q.status, q.claim_seq, q.priority, q.scheduled_time,
                         w.priority, w.wait_since, w.resource_name, q.picked_by
                  FROM scheduler_job_queue q
                  LEFT JOIN scheduler_resource_waiter w ON w.job_id = q.job_id
                  WHERE q.job_id = ?
                  """)
              .setParameter(1, UuidRawConverter.toBytes(jobId))
              .getResultList();
      if (claims.isEmpty()) {
        return AcquireResult.SUPERSEDED;
      }
      Object[] claim = (Object[]) claims.get(0);
      if (!"RUNNING".equals(claim[0].toString())
          || ((Number) claim[1]).longValue() != claimSeq
          || !nodeId.equals(claim[7])) {
        return AcquireResult.SUPERSEDED;
      }

      Object[] limit = (Object[]) limits.get(0);
      int maxConcurrent = ((Number) limit[0]).intValue();
      int retryDelayMs = ((Number) limit[1]).intValue();
      // The resource row serializes acquisitions; this plain read has a fresh snapshot.
      // language=Oracle
      List<?> permits =
          NativeQueries.create(
                  ctx.em(),
                  """
                  SELECT id FROM scheduler_resource_permit
                  WHERE resource_name = ?
                  """)
              .setParameter(1, resource)
              .getResultList();
      int active = permits.size();
      UUID permitId = ResourcePermitEntity.idFor(resource, jobId, claimSeq);
      for (Object row : permits) {
        if (permitId.equals(OracleJobRowMapper.uuidOrNull(row))) {
          return AcquireResult.ACQUIRED;
        }
      }
      int free = maxConcurrent - active;
      if (free <= 0 || waitersAhead(resource, jobId, claim, free) >= free) {
        return parkWaiter(resource, jobId, claimSeq, claim, retryDelayMs);
      }

      // Retain the capacity guard on the write as a final safety check.
      // language=Oracle
      String insertSql =
          """
          INSERT INTO scheduler_resource_permit (id, resource_name, job_id, node_id, acquired_at)
          SELECT ?, resource_name, ?, ?, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
          FROM scheduler_resource_limit
          WHERE resource_name = ?
            AND (SELECT COUNT(*) FROM scheduler_resource_permit
                 WHERE resource_name = ?) < max_concurrent
          """;
      int inserted =
          NativeQueries.create(ctx.em(), insertSql)
              .setParameter(
                  1,
                  UuidRawConverter.toBytes(ResourcePermitEntity.idFor(resource, jobId, claimSeq)))
              .setParameter(2, UuidRawConverter.toBytes(jobId))
              .setParameter(3, nodeId)
              .setParameter(4, resource)
              .setParameter(5, resource)
              .executeUpdate();
      if (inserted == 0) {
        return parkWaiter(resource, jobId, claimSeq, claim, retryDelayMs);
      }
      if (claim[4] != null) {
        // The claim may have moved to another resource and parked there since the claim read.
        deleteWaiter(resource, jobId);
      }
      return AcquireResult.ACQUIRED;
    } catch (IllegalArgumentException e) {
      throw e;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("try acquire permit", e);
    }
  }

  private int waitersAhead(String resource, UUID jobId, Object[] claim, int free) {
    int priority =
        ((Number) (claim[4] != null && resource.equals(claim[6]) ? claim[4] : claim[2])).intValue();
    Object waitSince = claim[4] != null && resource.equals(claim[6]) ? claim[5] : claim[3];
    // language=Oracle
    String sql =
        """
        SELECT w.job_id FROM scheduler_resource_waiter w
        JOIN scheduler_job_queue q ON q.job_id = w.job_id
        WHERE w.resource_name = ? AND w.lease_until > CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
          AND q.status IN ('PENDING', 'RUNNING') AND w.job_id <> ?
          AND (w.priority > ? OR (w.priority = ? AND w.wait_since < ?)
            OR (w.priority = ? AND w.wait_since = ? AND w.job_id < ?))
        ORDER BY w.priority DESC, w.wait_since ASC, w.job_id ASC FETCH FIRST ? ROWS ONLY
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, resource)
        .setParameter(2, UuidRawConverter.toBytes(jobId))
        .setParameter(3, priority)
        .setParameter(4, priority)
        .setParameter(5, waitSince)
        .setParameter(6, priority)
        .setParameter(7, waitSince)
        .setParameter(8, UuidRawConverter.toBytes(jobId))
        .setParameter(9, free)
        .getResultList()
        .size();
  }

  private AcquireResult parkWaiter(
      String resource, UUID jobId, long claimSeq, Object[] claim, int retryDelayMs) {
    boolean paused = OracleJobTerminalOperations.retryIntoPausedBatch(ctx, jobId);
    // language=Oracle
    String sql =
        """
        UPDATE scheduler_job_queue
        SET status = ?, paused_from_status = ?, last_error = ?,
            scheduled_time = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP) + NUMTODSINTERVAL(? / 1000, 'SECOND'),
            picked_by = NULL, picked_at = NULL, updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), version = version + 1
        WHERE job_id = ? AND status = 'RUNNING' AND claim_seq = ?
        """;
    int updated =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, paused ? "PAUSED" : "PENDING")
            .setParameter(2, paused ? "PENDING" : null)
            .setParameter(3, "Waiting for resource: " + resource)
            .setParameter(4, retryDelayMs)
            .setParameter(5, UuidRawConverter.toBytes(jobId))
            .setParameter(6, claimSeq)
            .executeUpdate();
    if (updated == 0) {
      return AcquireResult.SUPERSEDED;
    }
    // Skip a locked job row instead of waiting for it. cancelJob, the terminal writes, delete and
    // save all lock this queue row before the job row. Skipping keeps any other job-row writer
    // from deadlocking with this park; a skipped row parks the job without a waiter row.
    // Write the waiter row only while the job still names this resource.
    // language=Oracle
    String currentResource =
        """
        SELECT resource_name FROM scheduler_job WHERE job_id = ? FOR UPDATE SKIP LOCKED
        """;
    List<?> resources =
        NativeQueries.create(ctx.em(), currentResource)
            .setParameter(1, UuidRawConverter.toBytes(jobId))
            .getResultList();
    if (resources.isEmpty() || !resource.equals(resources.get(0))) {
      return AcquireResult.AT_CAPACITY;
    }

    long leaseMillis = ResourceWaiterLease.leaseMillis(retryDelayMs);
    int renewed = 0;
    if (claim[4] != null) {
      // language=Oracle
      String renew =
          """
          UPDATE scheduler_resource_waiter
          SET lease_until = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP) + NUMTODSINTERVAL(? / 1000, 'SECOND'),
              resource_name = ?, priority = ?, wait_since = ?
          WHERE job_id = ?
          """;
      renewed =
          NativeQueries.create(ctx.em(), renew)
              .setParameter(1, leaseMillis)
              .setParameter(2, resource)
              .setParameter(3, claim[4] != null && resource.equals(claim[6]) ? claim[4] : claim[2])
              .setParameter(4, claim[4] != null && resource.equals(claim[6]) ? claim[5] : claim[3])
              .setParameter(5, UuidRawConverter.toBytes(jobId))
              .executeUpdate();
    }
    // The stale sweep can delete the row after the claim read it. Write it back with the keys
    // the waiters-ahead count used.
    if (renewed == 0) {
      // language=Oracle
      String insert =
          """
          INSERT INTO scheduler_resource_waiter
            (job_id, resource_name, priority, wait_since, lease_until)
          VALUES (?, ?, ?, ?, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP) + NUMTODSINTERVAL(? / 1000, 'SECOND'))
          """;
      NativeQueries.create(ctx.em(), insert)
          .setParameter(1, UuidRawConverter.toBytes(jobId))
          .setParameter(2, resource)
          .setParameter(3, claim[4] != null && resource.equals(claim[6]) ? claim[4] : claim[2])
          .setParameter(4, claim[4] != null && resource.equals(claim[6]) ? claim[5] : claim[3])
          .setParameter(5, leaseMillis)
          .executeUpdate();
    }
    return AcquireResult.AT_CAPACITY;
  }

  private int deleteWaiter(String resource, UUID jobId) {
    // language=Oracle
    String sql =
        """
        DELETE FROM scheduler_resource_waiter WHERE job_id = ? AND resource_name = ?
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidRawConverter.toBytes(jobId))
        .setParameter(2, resource)
        .executeUpdate();
  }

  @Override
  public List<WokenWaiter> wakeWaiters(String resource) {
    try {
      // language=Oracle
      String lock =
          """
          SELECT max_concurrent, retry_delay_ms FROM scheduler_resource_limit
          WHERE resource_name = ? FOR UPDATE
          """;
      List<?> limits =
          NativeQueries.create(ctx.em(), lock).setParameter(1, resource).getResultList();
      if (limits.isEmpty()) {
        return List.of();
      }
      int max = ((Number) ((Object[]) limits.get(0))[0]).intValue();
      // language=Oracle
      String heads =
          """
          SELECT w.job_id, q.status, w.priority, q.execution_target, w.wait_since, q.scheduled_time
          FROM scheduler_resource_waiter w JOIN scheduler_job_queue q ON q.job_id = w.job_id
          WHERE w.resource_name = ? AND w.lease_until > CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
            AND q.status IN ('PENDING', 'RUNNING')
          ORDER BY w.priority DESC, w.wait_since ASC, w.job_id ASC FETCH FIRST ? ROWS ONLY
          """;
      List<?> rows =
          NativeQueries.create(ctx.em(), heads)
              .setParameter(1, resource)
              .setParameter(2, max)
              .getResultList();
      if (rows.isEmpty()) {
        return List.of();
      }
      // READ COMMITTED sees committed permits after locking the resource.
      // language=Oracle
      String held =
          """
          SELECT COUNT(*) FROM scheduler_resource_permit WHERE resource_name = ?
          """;
      int free =
          max
              - ((Number)
                      NativeQueries.create(ctx.em(), held)
                          .setParameter(1, resource)
                          .getSingleResult())
                  .intValue();
      if (free <= 0) {
        return List.of();
      }
      List<Object[]> pending = new ArrayList<>();
      Map<UUID, Integer> order = new HashMap<>();
      for (Object row : rows.subList(0, Math.min(free, rows.size()))) {
        Object[] head = (Object[]) row;
        order.put(OracleJobRowMapper.uuidOrNull(head[0]), order.size());
        if ("PENDING".equals(head[1].toString())) {
          pending.add(head);
        }
      }
      if (pending.isEmpty()) {
        return List.of();
      }
      String placeholders = String.join(", ", Collections.nCopies(pending.size(), "?"));
      // language=Oracle
      String available =
          """
          SELECT q.job_id, q.scheduled_time, c.resource_name FROM scheduler_job_queue q
          JOIN scheduler_job c ON c.job_id = q.job_id
          WHERE q.job_id IN (%s) AND q.status = 'PENDING' FOR UPDATE SKIP LOCKED
          """
              .formatted(placeholders);
      Query availableQuery = NativeQueries.create(ctx.em(), available);
      for (int i = 0; i < pending.size(); i++) {
        availableQuery.setParameter(i + 1, pending.get(i)[0]);
      }
      List<?> availableRows = availableQuery.getResultList();
      Map<UUID, Instant> locked = new HashMap<>();
      for (Object availableRow : availableRows) {
        Object[] lockedRow = (Object[]) availableRow;
        if (!resource.equals(lockedRow[2])) {
          continue;
        }
        locked.put(
            OracleJobRowMapper.uuidOrNull(lockedRow[0]), RowValues.instantOrNull(lockedRow[1]));
      }
      List<WokenWaiter> result = new ArrayList<>();
      for (Object[] row : pending) {
        // Skip a head whose due time changed after the line was read, as a user reschedule does.
        UUID jobId = OracleJobRowMapper.uuidOrNull(row[0]);
        if (!locked.containsKey(jobId)
            || !Objects.equals(RowValues.instantOrNull(row[5]), locked.get(jobId))) {
          continue;
        }
        // language=Oracle
        String wake =
            """
            UPDATE scheduler_job_queue SET scheduled_time = ?, updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), version = version + 1
            WHERE job_id = ? AND status = 'PENDING'
            """;
        if (NativeQueries.create(ctx.em(), wake)
                .setParameter(1, row[4])
                .setParameter(2, row[0])
                .executeUpdate()
            == 1) {
          result.add(
              new WokenWaiter(
                  OracleJobRowMapper.uuidOrNull(row[0]),
                  ((Number) row[2]).intValue(),
                  (String) row[3]));
        }
      }
      // Preserve waiter order among the heads whose queue rows were available.
      result.sort(Comparator.comparingInt(w -> order.get(w.jobId())));
      return result;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("wake resource waiters", e);
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<String> findResourcesWithWaiters(@Nullable String after, int limit) {
    // language=Oracle
    String sql =
        """
        SELECT DISTINCT resource_name FROM scheduler_resource_waiter
        ORDER BY resource_name FETCH FIRST ? ROWS ONLY
        """;
    if (after != null) {
      // language=Oracle
      sql =
          """
          SELECT DISTINCT resource_name FROM scheduler_resource_waiter
          WHERE resource_name > ?
          ORDER BY resource_name FETCH FIRST ? ROWS ONLY
          """;
    }
    try {
      Query query = NativeQueries.create(ctx.em(), sql);
      if (after != null) {
        query.setParameter(1, after);
        query.setParameter(2, limit);
      } else {
        query.setParameter(1, limit);
      }
      return query.getResultList();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find resources with waiters", e);
    }
  }

  @Override
  public PermitSweepPage sweepUnownedPermits(
      String nodeId, @Nullable UUID after, int limit, Predicate<UUID> workerUsesPermit) {
    try {
      return SqlResourcePermitSweep.sweep(
          ctx.em(), nodeId, after, limit, workerUsesPermit, SqlDialectCodec.ORACLE::uuid);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("sweep unowned resource permits", e);
    }
  }

  @Override
  public int deleteStaleWaiters(int limit) {
    // language=Oracle
    String sql =
        """
        SELECT w.job_id, w.lease_until FROM scheduler_resource_waiter w
        LEFT JOIN scheduler_job_queue q ON q.job_id = w.job_id
        WHERE q.job_id IS NULL OR q.status NOT IN ('PENDING', 'RUNNING', 'PAUSED') FETCH FIRST ? ROWS ONLY
        """;
    try {
      List<?> ids = NativeQueries.create(ctx.em(), sql).setParameter(1, limit).getResultList();
      int deleted = 0;
      // Fenced on the lease read above: a park that renewed the row after the read keeps it.
      for (Object value : ids) {
        Object[] row = (Object[]) value;
        deleted += deleteStaleWaiter(row[0], row[1]);
      }
      return deleted;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete stale resource waiters", e);
    }
  }

  private int deleteStaleWaiter(Object jobId, Object leaseUntil) {
    // language=Oracle
    String sql =
        """
        DELETE FROM scheduler_resource_waiter WHERE job_id = ? AND lease_until = ?
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, jobId)
        .setParameter(2, leaseUntil)
        .executeUpdate();
  }

  @Override
  public void releasePermit(String resource, UUID jobId, long claimSeq) {
    try {
      // language=Oracle
      String sql =
          """
          DELETE FROM scheduler_resource_permit WHERE id = ? AND resource_name = ? AND job_id = ?
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(
              1, UuidRawConverter.toBytes(ResourcePermitEntity.idFor(resource, jobId, claimSeq)))
          .setParameter(2, resource)
          .setParameter(3, UuidRawConverter.toBytes(jobId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("release resource permit", e);
    }
  }

  @Override
  public void releaseAllPermits(UUID jobId) {
    try {
      // language=Oracle
      String sql = "DELETE FROM scheduler_resource_permit WHERE job_id = ?";
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, UuidRawConverter.toBytes(jobId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("release all permits", e);
    }
  }

  @Override
  public int getPermitRetryDelay(String resource) {
    try {
      // language=Oracle
      String sql = "SELECT retry_delay_ms FROM scheduler_resource_limit WHERE resource_name = ?";
      return ((Number)
              NativeQueries.create(ctx.em(), sql).setParameter(1, resource).getSingleResult())
          .intValue();
    } catch (NoResultException e) {
      return ResourceLimitEntity.DEFAULT_RETRY_DELAY_MS;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("get permit retry delay", e);
    }
  }

  @Override
  public Optional<ResourceLimit> findResourceLimit(String name) {
    try {
      // language=Oracle
      String sql =
          """
          SELECT resource_name, max_concurrent, retry_delay_ms, description
          FROM scheduler_resource_limit WHERE resource_name = ?
          """;
      Object[] row =
          (Object[]) NativeQueries.create(ctx.em(), sql).setParameter(1, name).getSingleResult();
      return Optional.of(mapResourceLimit(row));
    } catch (NoResultException e) {
      return Optional.empty();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find resource limit", e);
    }
  }

  @Override
  public List<ResourceLimit> listResourceLimits() {
    try {
      // language=Oracle
      String sql =
          """
          SELECT resource_name, max_concurrent, retry_delay_ms, description
          FROM scheduler_resource_limit
          """;
      List<?> rows = NativeQueries.create(ctx.em(), sql).getResultList();
      List<ResourceLimit> limits = new ArrayList<>(rows.size());
      for (Object row : rows) {
        limits.add(mapResourceLimit((Object[]) row));
      }
      return limits;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("list resource limits", e);
    }
  }

  private static ResourceLimit mapResourceLimit(Object[] row) {
    return new ResourceLimit(
        (String) row[0],
        ((Number) row[1]).intValue(),
        Duration.ofMillis(((Number) row[2]).intValue()),
        (String) row[3]);
  }

  @Override
  public void configureResource(
      String name, int maxConcurrent, int retryDelayMs, String description) {
    try {
      // MERGE lets two sessions that both miss the row both insert, so one fails with ORA-00001.
      // language=Oracle
      String updateSql =
          """
          UPDATE scheduler_resource_limit
          SET max_concurrent = ?, retry_delay_ms = ?, description = ?,
              updated_at = CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)
          WHERE resource_name = ?
          """;
      Query updateQuery =
          NativeQueries.create(ctx.em(), updateSql)
              .setParameter(1, maxConcurrent)
              .setParameter(2, retryDelayMs)
              .setParameter(3, description)
              .setParameter(4, name);
      if (updateQuery.executeUpdate() > 0) {
        return;
      }

      // language=Oracle
      String insertSql =
          """
          INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_resource_limit(resource_name)) */
          INTO scheduler_resource_limit
            (resource_name, max_concurrent, retry_delay_ms, description, created_at, updated_at)
          VALUES (?, ?, ?, ?, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP),
                  CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP))
          """;
      int inserted =
          NativeQueries.create(ctx.em(), insertSql)
              .setParameter(1, name)
              .setParameter(2, maxConcurrent)
              .setParameter(3, retryDelayMs)
              .setParameter(4, description)
              .executeUpdate();
      if (inserted > 0) {
        return;
      }

      if (updateQuery.executeUpdate() == 0) {
        throw new IllegalStateException(
            "Resource limit '" + name + "' was deleted while it was being configured");
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("configure resource", e);
    }
  }

  @Override
  public int cleanupOrphanedPermits(List<String> staleNodeIds) {
    if (staleNodeIds.isEmpty()) {
      return 0;
    }
    try {
      int deleted = 0;
      for (int start = 0; start < staleNodeIds.size(); start += PERMIT_CLEANUP_CHUNK_SIZE) {
        deleted +=
            cleanupOrphanedPermitsChunk(
                staleNodeIds.subList(
                    start, Math.min(start + PERMIT_CLEANUP_CHUNK_SIZE, staleNodeIds.size())));
      }
      return deleted;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("cleanup orphaned permits", e);
    }
  }

  @Override
  public int cleanupPermitsOfMissingNodes(Instant acquiredBefore) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(acquiredBefore);
      return NativeQueries.create(
              ctx.em(),
              """
              DELETE FROM scheduler_resource_permit p
              WHERE p.acquired_at %s ? AND NOT EXISTS (
                SELECT 1 FROM scheduler_node n WHERE n.node_id = p.node_id)
              AND NOT EXISTS (
                SELECT 1 FROM scheduler_job_queue q
                WHERE q.job_id = p.job_id AND q.status = 'RUNNING' AND q.picked_by = p.node_id)
              """
                  .formatted(bound.operator()))
          .setParameter(1, bound.timestamp())
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("cleanup permits of missing nodes", e);
    }
  }

  private int cleanupOrphanedPermitsChunk(List<String> staleNodeIds) {
    String placeholders = String.join(",", Collections.nCopies(staleNodeIds.size(), "?"));
    // language=Oracle
    String sql =
        """
        DELETE FROM scheduler_resource_permit p
        WHERE p.node_id IN (%s) AND NOT EXISTS (
          SELECT 1 FROM scheduler_job_queue q
          WHERE q.job_id = p.job_id AND q.status = 'RUNNING' AND q.picked_by = p.node_id)
        """
            .formatted(placeholders);
    Query query = NativeQueries.create(ctx.em(), sql);
    int parameter = 1;
    for (String nodeId : staleNodeIds) {
      query.setParameter(parameter++, nodeId);
    }
    return query.executeUpdate();
  }

  private void prepareCondition(WorkflowConditionEntity condition) {
    if (condition.getId() == null) {
      condition.setId(UuidV7Factory.create());
    }
    if (condition.getCreatedAt() == null) {
      condition.setCreatedAt(Instant.now());
    }
  }

  @SuppressWarnings("unchecked")
  private List<WorkflowConditionEntity> findConditions(
      String whereClause, List<Object> params, String orderClause) {
    return findConditions(whereClause, params, orderClause, 0);
  }

  @SuppressWarnings("unchecked")
  private List<WorkflowConditionEntity> findConditions(
      String whereClause, List<Object> params, String orderClause, int maxResults) {
    // language=Oracle
    String sqlPrefix =
        """
        SELECT id, parent_job_id, child_job_id, condition_type, condition_expression,
               condition_priority, definition_order, created_at
        FROM scheduler_workflow_condition
        """;
    Query query = NativeQueries.create(ctx.em(), sqlPrefix + whereClause + " " + orderClause);
    for (int i = 0; i < params.size(); i++) {
      query.setParameter(i + 1, params.get(i));
    }
    if (maxResults > 0) {
      query.setMaxResults(maxResults);
    }
    List<WorkflowConditionEntity> conditions =
        ((List<Object[]>) query.getResultList())
            .stream().map(OracleAuxiliaryOperations::mapCondition).toList();
    return WorkflowConditionOrdering.sorted(conditions);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsForCompletion(UUID parentJobId) {
    // READ COMMITTED already reads current committed rows per statement.
    return findConditionsByParentJobId(parentJobId);
  }
}
