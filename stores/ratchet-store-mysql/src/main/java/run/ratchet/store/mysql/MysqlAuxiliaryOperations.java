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
import java.util.Set;
import java.util.TreeSet;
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
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.store.spi.ResourceWaiterLease;
import run.ratchet.store.sql.ExclusiveMicrosecondCutoff;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlOperations;
import run.ratchet.store.util.RowValues;
import run.ratchet.store.util.SqlResourcePermitSweep;
import run.ratchet.store.util.WorkflowConditionOrdering;

final class MysqlAuxiliaryOperations implements SqlOperations.Auxiliary {

  private static final int PERMIT_CLEANUP_CHUNK_SIZE = 500;

  private final MysqlStoreContext ctx;

  MysqlAuxiliaryOperations(MysqlStoreContext ctx) {
    this.ctx = ctx;
  }

  private static WorkflowConditionEntity mapCondition(Object[] row) {
    WorkflowConditionEntity condition = new WorkflowConditionEntity();
    condition.setId(MysqlJobRowMapper.uuidOrNull(row[0]));
    condition.setParentJobId(MysqlJobRowMapper.uuidOrNull(row[1]));
    condition.setChildJobId(MysqlJobRowMapper.uuidOrNull(row[2]));
    condition.setConditionType(WorkflowCondition.ConditionType.valueOf(row[3].toString()));
    condition.setConditionExpression(row[4] == null ? null : row[4].toString());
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
    // language=MySQL
    String sql =
        """
        INSERT INTO scheduler_workflow_condition
          (id, parent_job_id, child_job_id, condition_type, condition_expression,
           condition_priority, definition_order, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON DUPLICATE KEY UPDATE
          parent_job_id = VALUES(parent_job_id),
          child_job_id = VALUES(child_job_id),
          condition_type = VALUES(condition_type),
          condition_expression = VALUES(condition_expression),
          condition_priority = VALUES(condition_priority),
          definition_order = VALUES(definition_order),
          created_at = VALUES(created_at)
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidByteArrayConverter.toBytes(condition.getId()))
        .setParameter(2, UuidByteArrayConverter.toBytes(condition.getParentJobId()))
        .setParameter(3, UuidByteArrayConverter.toBytes(condition.getChildJobId()))
        .setParameter(4, condition.getConditionType().name())
        .setParameter(5, condition.getConditionExpression())
        .setParameter(6, condition.getConditionPriority())
        .setParameter(7, condition.getDefinitionOrder())
        .setParameter(8, Timestamp.from(condition.getCreatedAt()))
        .executeUpdate();
    return condition;
  }

  @Override
  public WorkflowConditionEntity findConditionById(UUID id) {
    List<WorkflowConditionEntity> results =
        findConditions(
            "WHERE id = ?",
            List.of(UuidByteArrayConverter.toBytes(id)),
            "ORDER BY condition_priority ASC, definition_order ASC",
            1);
    return results.isEmpty() ? null : results.get(0);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByParentJobId(UUID parentJobId) {
    return findConditionsByParentJobId(parentJobId, false);
  }

  List<WorkflowConditionEntity> findConditionsByParentJobId(UUID parentJobId, boolean sharedLock) {
    return findConditions(
        "WHERE parent_job_id = ?",
        List.of(UuidByteArrayConverter.toBytes(parentJobId)),
        "ORDER BY condition_priority ASC, definition_order ASC",
        0,
        sharedLock);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByChildJobId(UUID childJobId) {
    return findConditions(
        "WHERE child_job_id = ?",
        List.of(UuidByteArrayConverter.toBytes(childJobId)),
        "ORDER BY condition_priority ASC, definition_order ASC");
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsByType(
      UUID parentJobId, WorkflowCondition.ConditionType type) {
    return findConditions(
        "WHERE parent_job_id = ? AND condition_type = ?",
        List.of(UuidByteArrayConverter.toBytes(parentJobId), type.name()),
        "ORDER BY condition_priority ASC, definition_order ASC");
  }

  @Override
  public void deleteConditionById(UUID id) {
    NativeQueries.create(ctx.em(), "DELETE FROM scheduler_workflow_condition WHERE id = ?")
        .setParameter(1, UuidByteArrayConverter.toBytes(id))
        .executeUpdate();
  }

  @Override
  public void deleteConditionsByParentJobId(UUID parentJobId) {
    NativeQueries.create(
            ctx.em(), "DELETE FROM scheduler_workflow_condition WHERE parent_job_id = ?")
        .setParameter(1, UuidByteArrayConverter.toBytes(parentJobId))
        .executeUpdate();
  }

  @Override
  public void deleteConditionsByChildJobId(UUID childJobId) {
    NativeQueries.create(
            ctx.em(), "DELETE FROM scheduler_workflow_condition WHERE child_job_id = ?")
        .setParameter(1, UuidByteArrayConverter.toBytes(childJobId))
        .executeUpdate();
  }

  @Override
  public long countConditionsByParentJobId(UUID parentJobId) {
    Object result =
        NativeQueries.create(
                ctx.em(),
                "SELECT COUNT(*) FROM scheduler_workflow_condition WHERE parent_job_id = ?")
            .setParameter(1, UuidByteArrayConverter.toBytes(parentJobId))
            .getSingleResult();
    return ((Number) result).longValue();
  }

  @Override
  public AcquireResult tryAcquirePermit(String resource, UUID jobId, long claimSeq, String nodeId) {
    try {
      // language=MySQL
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
      // This must be the first consistent read after locking the resource (REPEATABLE READ).
      // language=MySQL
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
              .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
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
      // The claim read above created the REPEATABLE READ view after the limit lock, so this
      // read sees permits committed by earlier acquirers. A locking read took next-key and gap
      // locks on idx_resource_permit_resource, blocking other resources' inserts and deadlocking.
      // language=MySQL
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
        if (permitId.equals(MysqlJobRowMapper.uuidOrNull(row))) {
          return AcquireResult.ACQUIRED;
        }
      }
      int free = maxConcurrent - active;
      if (free <= 0 || waitersAhead(resource, jobId, claim, free) >= free) {
        return parkWaiter(resource, jobId, claimSeq, claim, retryDelayMs);
      }

      ResourcePermitEntity permit = ResourcePermitEntity.create(resource, jobId, claimSeq, nodeId);
      ctx.em().persist(permit);
      ctx.em().flush();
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
    // language=MySQL
    String sql =
        """
        SELECT w.job_id FROM scheduler_resource_waiter w
        JOIN scheduler_job_queue q ON q.job_id = w.job_id
        WHERE w.resource_name = ? AND w.lease_until > NOW(3)
          AND q.status IN ('PENDING', 'RUNNING') AND w.job_id <> ?
          AND (w.priority > ? OR (w.priority = ? AND w.wait_since < ?)
            OR (w.priority = ? AND w.wait_since = ? AND w.job_id < ?))
        ORDER BY w.priority DESC, w.wait_since ASC, w.job_id ASC LIMIT ?
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, resource)
        .setParameter(2, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(3, priority)
        .setParameter(4, priority)
        .setParameter(5, waitSince)
        .setParameter(6, priority)
        .setParameter(7, waitSince)
        .setParameter(8, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(9, free)
        .getResultList()
        .size();
  }

  private AcquireResult parkWaiter(
      String resource, UUID jobId, long claimSeq, Object[] claim, int retryDelayMs) {
    boolean paused = MysqlJobTerminalOperations.retryIntoPausedBatch(ctx, jobId);
    // language=MySQL
    String sql =
        """
        UPDATE scheduler_job_queue
        SET status = ?, paused_from_status = ?, last_error = ?,
            scheduled_time = TIMESTAMPADD(MICROSECOND, ?, NOW(3)),
            picked_by = NULL, picked_at = NULL, updated_at = NOW(3), version = version + 1
        WHERE job_id = ? AND status = 'RUNNING' AND claim_seq = ?
        """;
    int updated =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, paused ? "PAUSED" : "PENDING")
            .setParameter(2, paused ? "PENDING" : null)
            .setParameter(3, "Waiting for resource: " + resource)
            .setParameter(4, retryDelayMs * 1000L)
            .setParameter(5, UuidByteArrayConverter.toBytes(jobId))
            .setParameter(6, claimSeq)
            .executeUpdate();
    if (updated == 0) {
      return AcquireResult.SUPERSEDED;
    }
    // Skip a locked job row instead of waiting for it. cancelJob, the terminal mark writes, delete
    // and save all lock this queue row before the job row. Skipping keeps any other job-row writer
    // from deadlocking with this park; a skipped row parks the job without a waiter row.
    // Write the waiter row only while the job still names this resource.
    // language=MySQL
    String currentResource =
        """
        SELECT resource_name FROM scheduler_job WHERE job_id = ? FOR UPDATE SKIP LOCKED
        """;
    List<?> resources =
        NativeQueries.create(ctx.em(), currentResource)
            .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
            .getResultList();
    if (resources.isEmpty() || !resource.equals(resources.get(0))) {
      return AcquireResult.AT_CAPACITY;
    }

    long leaseMicros = ResourceWaiterLease.leaseMillis(retryDelayMs) * 1000L;
    int renewed = 0;
    if (claim[4] != null) {
      // language=MySQL
      String renew =
          """
          UPDATE scheduler_resource_waiter
          SET lease_until = TIMESTAMPADD(MICROSECOND, ?, NOW(3)),
              resource_name = ?, priority = ?, wait_since = ?
          WHERE job_id = ?
          """;
      renewed =
          NativeQueries.create(ctx.em(), renew)
              .setParameter(1, leaseMicros)
              .setParameter(2, resource)
              .setParameter(3, claim[4] != null && resource.equals(claim[6]) ? claim[4] : claim[2])
              .setParameter(4, claim[4] != null && resource.equals(claim[6]) ? claim[5] : claim[3])
              .setParameter(5, UuidByteArrayConverter.toBytes(jobId))
              .executeUpdate();
    }
    // The stale sweep can delete the row after the claim read it. Write it back with the keys
    // the waiters-ahead count used.
    if (renewed == 0) {
      // language=MySQL
      String insert =
          """
          INSERT INTO scheduler_resource_waiter
            (job_id, resource_name, priority, wait_since, lease_until)
          VALUES (?, ?, ?, ?, TIMESTAMPADD(MICROSECOND, ?, NOW(3)))
          """;
      NativeQueries.create(ctx.em(), insert)
          .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
          .setParameter(2, resource)
          .setParameter(3, claim[4] != null && resource.equals(claim[6]) ? claim[4] : claim[2])
          .setParameter(4, claim[4] != null && resource.equals(claim[6]) ? claim[5] : claim[3])
          .setParameter(5, leaseMicros)
          .executeUpdate();
    }
    return AcquireResult.AT_CAPACITY;
  }

  private int deleteWaiter(String resource, UUID jobId) {
    // language=MySQL
    String sql =
        """
        DELETE FROM scheduler_resource_waiter WHERE job_id = ? AND resource_name = ?
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(2, resource)
        .executeUpdate();
  }

  @Override
  public List<WokenWaiter> wakeWaiters(String resource) {
    try {
      // language=MySQL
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
      // language=MySQL
      String heads =
          """
          SELECT w.job_id, q.status, w.priority, q.execution_target, w.wait_since, q.scheduled_time
          FROM scheduler_resource_waiter w JOIN scheduler_job_queue q ON q.job_id = w.job_id
          WHERE w.resource_name = ? AND w.lease_until > NOW(3)
            AND q.status IN ('PENDING', 'RUNNING')
          ORDER BY w.priority DESC, w.wait_since ASC, w.job_id ASC LIMIT ?
          """;
      List<?> rows =
          NativeQueries.create(ctx.em(), heads)
              .setParameter(1, resource)
              .setParameter(2, max)
              .getResultList();
      if (rows.isEmpty()) {
        return List.of();
      }
      // REQUIRES_NEW makes the heads read the first snapshot read, after the resource lock.
      // Permits are inserted under that lock, so none are missing from the snapshot. An in-flight
      // release or clean-up can only under-count free capacity; it wakes waiters after committing.
      // language=MySQL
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
        order.put(MysqlJobRowMapper.uuidOrNull(head[0]), order.size());
        if ("PENDING".equals(head[1].toString())) {
          pending.add(head);
        }
      }
      if (pending.isEmpty()) {
        return List.of();
      }
      String placeholders = String.join(", ", Collections.nCopies(pending.size(), "?"));
      // language=MySQL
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
            MysqlJobRowMapper.uuidOrNull(lockedRow[0]), RowValues.instantOrNull(lockedRow[1]));
      }
      List<WokenWaiter> result = new ArrayList<>();
      for (Object[] row : pending) {
        // Skip a head whose due time changed after the line was read, as a user reschedule does.
        UUID jobId = MysqlJobRowMapper.uuidOrNull(row[0]);
        if (!locked.containsKey(jobId)
            || !Objects.equals(RowValues.instantOrNull(row[5]), locked.get(jobId))) {
          continue;
        }
        // language=MySQL
        String wake =
            """
            UPDATE scheduler_job_queue SET scheduled_time = ?, updated_at = NOW(3), version = version + 1
            WHERE job_id = ? AND status = 'PENDING'
            """;
        if (NativeQueries.create(ctx.em(), wake)
                .setParameter(1, row[4])
                .setParameter(2, row[0])
                .executeUpdate()
            == 1) {
          result.add(
              new WokenWaiter(
                  MysqlJobRowMapper.uuidOrNull(row[0]),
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
    // language=MySQL
    String sql =
        """
        SELECT DISTINCT resource_name FROM scheduler_resource_waiter
        ORDER BY resource_name LIMIT ?
        """;
    if (after != null) {
      // language=MySQL
      sql =
          """
          SELECT DISTINCT resource_name FROM scheduler_resource_waiter
          WHERE resource_name > ?
          ORDER BY resource_name LIMIT ?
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
          ctx.em(), nodeId, after, limit, workerUsesPermit, SqlDialectCodec.MYSQL::uuid);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("sweep unowned resource permits", e);
    }
  }

  @Override
  public int deleteStaleWaiters(int limit) {
    // language=MySQL
    String sql =
        """
        SELECT w.job_id, w.lease_until FROM scheduler_resource_waiter w
        LEFT JOIN scheduler_job_queue q ON q.job_id = w.job_id
        WHERE q.job_id IS NULL OR q.status NOT IN ('PENDING', 'RUNNING', 'PAUSED') LIMIT ?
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
    // language=MySQL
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
      // language=MySQL
      String sql =
          """
          DELETE FROM scheduler_resource_permit WHERE id = ? AND resource_name = ? AND job_id = ?
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(
              1,
              UuidByteArrayConverter.toBytes(ResourcePermitEntity.idFor(resource, jobId, claimSeq)))
          .setParameter(2, resource)
          .setParameter(3, UuidByteArrayConverter.toBytes(jobId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("release resource permit", e);
    }
  }

  @Override
  public void releaseAllPermits(UUID jobId) {
    try {
      // language=MySQL
      String sql = "DELETE FROM scheduler_resource_permit WHERE job_id = ?";
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("release all permits", e);
    }
  }

  @Override
  public int getPermitRetryDelay(String resource) {
    try {
      // language=MySQL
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
      // language=MySQL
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
      // language=MySQL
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
      // language=MySQL
      String sql =
          """
          INSERT INTO scheduler_resource_limit
            (resource_name, max_concurrent, retry_delay_ms, description, created_at, updated_at)
          VALUES (?, ?, ?, ?, NOW(3), NOW(3))
          ON DUPLICATE KEY UPDATE
            max_concurrent = VALUES(max_concurrent),
            retry_delay_ms = VALUES(retry_delay_ms),
            description = VALUES(description),
            updated_at = NOW(3)
          """;
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, name)
          .setParameter(2, maxConcurrent)
          .setParameter(3, retryDelayMs)
          .setParameter(4, description)
          .executeUpdate();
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
      return cleanupPermits(staleNodeIds, null);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("cleanup orphaned permits", e);
    }
  }

  @Override
  public int cleanupPermitsOfMissingNodes(Instant acquiredBefore) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(Objects.requireNonNull(acquiredBefore));
      // Keep scheduler_node out of locking statements to avoid heartbeat-upsert gap locks.
      List<String> missing =
          ((List<?>)
                  NativeQueries.create(
                          ctx.em(),
                          """
                          SELECT DISTINCT p.node_id FROM scheduler_resource_permit p
                          LEFT JOIN scheduler_node n ON n.node_id = p.node_id
                          WHERE n.node_id IS NULL AND p.acquired_at %s ?
                          """
                              .formatted(bound.operator()))
                      .setParameter(1, bound.timestamp())
                      .getResultList())
              .stream().map(Object::toString).toList();
      return cleanupPermits(missing, bound);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("cleanup permits of missing nodes", e);
    }
  }

  private List<String> discoverPermitResources(List<String> staleNodeIds) {
    String placeholders = String.join(",", Collections.nCopies(staleNodeIds.size(), "?"));
    Query discovery =
        NativeQueries.create(
            ctx.em(),
            """
                SELECT DISTINCT resource_name FROM scheduler_resource_permit
                WHERE node_id IN (%s)
                """
                .formatted(placeholders));
    for (int i = 0; i < staleNodeIds.size(); i++) {
      discovery.setParameter(i + 1, staleNodeIds.get(i));
    }
    return ((List<?>) discovery.getResultList()).stream().map(Object::toString).toList();
  }

  private int cleanupPermits(List<String> nodeIds, ExclusiveMicrosecondCutoff acquiredBefore) {
    List<List<String>> chunks = new ArrayList<>();
    Set<String> discovered = new TreeSet<>();
    for (int start = 0; start < nodeIds.size(); start += PERMIT_CLEANUP_CHUNK_SIZE) {
      List<String> chunk =
          nodeIds.subList(start, Math.min(start + PERMIT_CLEANUP_CHUNK_SIZE, nodeIds.size()));
      chunks.add(chunk);
      discovered.addAll(discoverPermitResources(chunk));
    }
    List<String> resources = new ArrayList<>(discovered);
    Set<String> storedKeys = new TreeSet<>();
    if (!resources.isEmpty()) {
      String placeholders = String.join(",", Collections.nCopies(resources.size(), "?"));
      Query keys =
          NativeQueries.create(
              ctx.em(),
              """
                  SELECT resource_name FROM scheduler_resource_limit
                  WHERE resource_name IN (%s)
                  """
                  .formatted(placeholders));
      for (int i = 0; i < resources.size(); i++) {
        keys.setParameter(i + 1, resources.get(i));
      }
      for (Object key : keys.getResultList()) {
        storedKeys.add(key.toString());
      }
    }
    // Lock the union across ALL node chunks in one ascending pass before any delete, matching
    // acquire's limit-before-permit order. Sort the stored limit keys, not the permit spellings:
    // the collation ignores case, so "a" and "A" name the same row, and only the stored keys
    // give every cleanup the same order. The delete read matches the discovered names by
    // collation, so it covers every case variant and names with no limit row.
    // Late permits are removed by the next stale-node sweep while the row remains, or the
    // missing-node sweep after the row is gone and the permit is older than its cutoff.
    for (String resource : storedKeys) {
      NativeQueries.create(
              ctx.em(),
              """
              SELECT resource_name FROM scheduler_resource_limit
              WHERE resource_name = ? FOR UPDATE
              """)
          .setParameter(1, resource)
          .getResultList();
    }
    if (resources.isEmpty()) return 0;
    // The ids come from one snapshot at either isolation level. A permit is inserted after its
    // claim commits, so a permit in the snapshot has its claim there too, and a chosen id
    // belongs to a claim that has ended. Later permits wait for another cleanup. No queue row
    // is locked.
    List<Object> deletableIds = new ArrayList<>();
    String resourcePlaceholders = String.join(",", Collections.nCopies(resources.size(), "?"));
    for (List<String> chunk : chunks) {
      String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
      Query deletable =
          NativeQueries.create(
              ctx.em(),
              """
                  SELECT p.id FROM scheduler_resource_permit p
                  LEFT JOIN scheduler_job_queue q
                    ON q.job_id = p.job_id AND q.status = 'RUNNING' AND q.picked_by = p.node_id
                  WHERE p.node_id IN (%s)
                  """
                      .formatted(placeholders)
                  + (acquiredBefore == null
                      ? ""
                      : "AND p.acquired_at " + acquiredBefore.operator() + " ?\n")
                  + """
                      AND p.resource_name IN (%s) AND q.job_id IS NULL
                      """
                      .formatted(resourcePlaceholders));
      int parameter = 1;
      for (String nodeId : chunk) {
        deletable.setParameter(parameter++, nodeId);
      }
      if (acquiredBefore != null) {
        deletable.setParameter(parameter++, acquiredBefore.timestamp());
      }
      for (String resource : resources) {
        deletable.setParameter(parameter++, resource);
      }
      deletableIds.addAll(deletable.getResultList());
    }
    int deleted = 0;
    for (int start = 0; start < deletableIds.size(); start += PERMIT_CLEANUP_CHUNK_SIZE) {
      List<Object> ids =
          deletableIds.subList(
              start, Math.min(start + PERMIT_CLEANUP_CHUNK_SIZE, deletableIds.size()));
      Query delete =
          NativeQueries.create(
              ctx.em(),
              """
                  DELETE FROM scheduler_resource_permit WHERE id IN (%s)
                  """
                  .formatted(String.join(",", Collections.nCopies(ids.size(), "?"))));
      for (int i = 0; i < ids.size(); i++) {
        delete.setParameter(i + 1, ids.get(i));
      }
      deleted += delete.executeUpdate();
    }
    return deleted;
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
    return findConditions(whereClause, params, orderClause, maxResults, false);
  }

  @SuppressWarnings("unchecked")
  private List<WorkflowConditionEntity> findConditions(
      String whereClause,
      List<Object> params,
      String orderClause,
      int maxResults,
      boolean sharedLock) {
    // language=MySQL
    String sqlPrefix =
        """
        SELECT id, parent_job_id, child_job_id, condition_type, condition_expression,
               condition_priority, definition_order, created_at
        FROM scheduler_workflow_condition
        """;
    Query query =
        NativeQueries.create(
            ctx.em(),
            sqlPrefix
                + whereClause
                + " "
                + orderClause
                + (sharedLock ? " LOCK IN SHARE MODE" : ""));
    for (int i = 0; i < params.size(); i++) {
      query.setParameter(i + 1, params.get(i));
    }
    if (maxResults > 0) {
      query.setMaxResults(maxResults);
    }
    List<WorkflowConditionEntity> conditions =
        ((List<Object[]>) query.getResultList())
            .stream().map(MysqlAuxiliaryOperations::mapCondition).toList();
    return WorkflowConditionOrdering.sorted(conditions);
  }

  @Override
  public List<WorkflowConditionEntity> findConditionsForCompletion(UUID parentJobId) {
    return findConditionsByParentJobId(parentJobId, true);
  }
}
