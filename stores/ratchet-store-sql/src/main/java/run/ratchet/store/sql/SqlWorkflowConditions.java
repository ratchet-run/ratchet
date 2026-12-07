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

import jakarta.persistence.Query;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.RowValues;
import run.ratchet.store.util.WorkflowConditionOrdering;

/** Shared workflow-condition reads and deletions within the caller's transaction. */
public final class SqlWorkflowConditions {
  private static final String SELECT_SQL =
      """
      SELECT id, parent_job_id, child_job_id, condition_type, condition_expression,
             condition_priority, definition_order, created_at
      FROM scheduler_workflow_condition
      """;
  private static final String ORDER_SQL = " ORDER BY condition_priority ASC, definition_order ASC";

  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;

  public SqlWorkflowConditions(AbstractSqlStoreContext ctx, SqlDialectCodec codec) {
    this.ctx = ctx;
    this.codec = codec;
  }

  public WorkflowConditionEntity findConditionById(UUID id) {
    int limit = codec == SqlDialectCodec.MYSQL || codec == SqlDialectCodec.ORACLE ? 1 : 0;
    var rows = findConditions("WHERE id = ?", List.of(codec.uuid(id)), limit, "");
    return rows.isEmpty() ? null : rows.get(0);
  }

  public List<WorkflowConditionEntity> findConditionsByParentJobId(UUID parentJobId) {
    return findConditions("WHERE parent_job_id = ?", List.of(codec.uuid(parentJobId)), 0, "");
  }

  public List<WorkflowConditionEntity> findConditionsByChildJobId(UUID childJobId) {
    return findConditions("WHERE child_job_id = ?", List.of(codec.uuid(childJobId)), 0, "");
  }

  public List<WorkflowConditionEntity> findConditionsByType(
      UUID parentJobId, WorkflowCondition.ConditionType type) {
    return findConditions(
        "WHERE parent_job_id = ? AND condition_type = ?",
        List.of(codec.uuid(parentJobId), type.name()),
        0,
        "");
  }

  public List<WorkflowConditionEntity> findConditionsForCompletion(UUID parentJobId) {
    // MySQL's default repeatable-read isolation needs the existing locking read.
    String lock = codec == SqlDialectCodec.MYSQL ? " LOCK IN SHARE MODE" : "";
    return findConditions("WHERE parent_job_id = ?", List.of(codec.uuid(parentJobId)), 0, lock);
  }

  public void deleteConditionById(UUID id) {
    delete("DELETE FROM scheduler_workflow_condition WHERE id = ?", id);
  }

  public void deleteConditionsByParentJobId(UUID parentJobId) {
    delete("DELETE FROM scheduler_workflow_condition WHERE parent_job_id = ?", parentJobId);
  }

  public void deleteConditionsByChildJobId(UUID childJobId) {
    delete("DELETE FROM scheduler_workflow_condition WHERE child_job_id = ?", childJobId);
  }

  private void delete(String sql, UUID id) {
    NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(id)).executeUpdate();
  }

  public long countConditionsByParentJobId(UUID parentJobId) {
    String sql = "SELECT COUNT(*) FROM scheduler_workflow_condition WHERE parent_job_id = ?";
    Object id = codec.uuid(parentJobId);
    if (codec == SqlDialectCodec.POSTGRESQL || codec == SqlDialectCodec.SQLSERVER) {
      return ctx.countByNative(sql, id);
    }
    Object result = NativeQueries.create(ctx.em(), sql).setParameter(1, id).getSingleResult();
    return ((Number) result).longValue();
  }

  public void prepareCondition(WorkflowConditionEntity condition) {
    if (condition.getId() == null) {
      condition.setId(UuidV7Factory.create());
    }
    if (condition.getCreatedAt() == null) {
      condition.setCreatedAt(Instant.now());
    }
  }

  @SuppressWarnings("unchecked")
  private List<WorkflowConditionEntity> findConditions(
      String predicate, List<Object> params, int limit, String lock) {
    Query query = NativeQueries.create(ctx.em(), SELECT_SQL + predicate + ORDER_SQL + lock);
    for (int i = 0; i < params.size(); i++) {
      query.setParameter(i + 1, params.get(i));
    }
    if (limit > 0) {
      query.setMaxResults(limit);
    }
    List<WorkflowConditionEntity> conditions =
        ((List<Object[]>) query.getResultList()).stream().map(this::mapCondition).toList();
    return WorkflowConditionOrdering.sorted(conditions);
  }

  private WorkflowConditionEntity mapCondition(Object[] row) {
    WorkflowConditionEntity condition = new WorkflowConditionEntity();
    condition.setId(RowValues.uuidOrNull(row[0]));
    condition.setParentJobId(RowValues.uuidOrNull(row[1]));
    condition.setChildJobId(RowValues.uuidOrNull(row[2]));
    condition.setConditionType(WorkflowCondition.ConditionType.valueOf(row[3].toString()));
    condition.setConditionExpression(
        codec == SqlDialectCodec.ORACLE
            ? RowValues.stringOrNull(row[4])
            : row[4] == null ? null : row[4].toString());
    condition.setConditionPriority(((Number) row[5]).intValue());
    condition.setDefinitionOrder(((Number) row[6]).intValue());
    condition.setCreatedAt(RowValues.instantOrNull(row[7]));
    return condition;
  }
}
