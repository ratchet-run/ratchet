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
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.RecurringJobRows;
import run.ratchet.store.util.SqlRecurringTags;

/** Writes recurring definitions and commits their occurrences in the caller's transaction. */
public abstract class SqlRecurringJobOperations implements RecurringJobStore {
  private final AbstractSqlStoreContext context;
  private final SqlDialectCodec codec;
  private final String insertSql;
  private final String updateSql;
  private final BiConsumer<String, UUID> reserveBusinessKey;

  private final Consumer<List<JobEntity>> insertChildren;
  private final TagStore occurrenceTags;
  private final String currentClaimSql;

  protected SqlRecurringJobOperations(
      AbstractSqlStoreContext context,
      SqlDialectCodec codec,
      String insertSql,
      String updateSql,
      BiConsumer<String, UUID> reserveBusinessKey,
      TagStore occurrenceTags,
      Consumer<List<JobEntity>> insertChildren) {
    this.context = context;
    this.codec = codec;
    this.insertSql = insertSql;
    this.updateSql = updateSql;
    this.reserveBusinessKey = reserveBusinessKey;
    this.occurrenceTags = occurrenceTags;
    this.insertChildren = Objects.requireNonNull(insertChildren, "insertChildren");
    this.currentClaimSql =
        codec.lockSqlWhere(
            "scheduler_recurring_job",
            "id = ? AND next_fire = ? AND is_paused = "
                + (codec == SqlDialectCodec.SQLSERVER ? "0" : "FALSE"),
            "id");
  }

  @Override
  public final UUID createRecurring(RecurringJobDefinition definition) {
    Instant created = definition.createdAt() != null ? definition.createdAt() : Instant.now();
    boolean active = JobEncryption.activeFor(definition.encryptedPayload());
    Query query = NativeQueries.create(context.em(), insertSql);
    int parameter = 1;
    query.setParameter(parameter++, codec.uuid(definition.id()));
    query.setParameter(parameter++, definition.priority());
    query.setParameter(parameter++, definition.maxRetries());
    query.setParameter(
        parameter++,
        definition.backoffPolicy() != null ? definition.backoffPolicy().name() : "NONE");
    query.setParameter(parameter++, definition.backoffParamMs());
    query.setParameter(parameter++, definition.timeoutSec());
    query.setParameter(parameter++, definition.cronExpr());
    query.setParameter(parameter++, definition.zoneId() != null ? definition.zoneId() : "UTC");
    query.setParameter(parameter++, Timestamp.from(definition.nextFire()));
    query.setParameter(parameter++, definition.paused());
    query.setParameter(
        parameter++, definition.pausedAt() != null ? Timestamp.from(definition.pausedAt()) : null);
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.payload(), active, ProtectedSurface.PAYLOAD_ARGS, definition.id()));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onSuccessPayload(),
            active,
            ProtectedSurface.ON_SUCCESS_PAYLOAD,
            definition.id()));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onFailurePayload(),
            active,
            ProtectedSurface.ON_FAILURE_PAYLOAD,
            definition.id()));
    query.setParameter(parameter++, definition.businessKey());
    query.setParameter(parameter++, definition.resourceName());
    query.setParameter(parameter++, definition.executionTarget());
    query.setParameter(parameter++, Timestamp.from(created));
    query.setParameter(parameter++, definition.callerPrincipal());
    query.setParameter(parameter++, active);
    query.setParameter(parameter++, definition.misfirePolicy().action().name());
    query.setParameter(parameter, definition.misfirePolicy().maxCatchUpExecutions());
    try {
      query.executeUpdate();
      if (definition.businessKey() != null) {
        reserveBusinessKey.accept(definition.businessKey(), definition.id());
      }
    } catch (RuntimeException e) {
      if (context.constraintDetector().isDuplicateBusinessKey(e)) {
        throw new RatchetTransientStoreException(
            "Active business key in use for recurring master " + definition.id(), e);
      }
      throw e;
    }
    return definition.id();
  }

  @Override
  public final boolean updateRecurring(UUID id, RecurringJobDefinition definition) {
    boolean active = JobEncryption.activeFor(definition.encryptedPayload());
    Query query = NativeQueries.create(context.em(), updateSql);
    int parameter = 1;
    query.setParameter(parameter++, definition.priority());
    query.setParameter(parameter++, definition.maxRetries());
    query.setParameter(
        parameter++,
        definition.backoffPolicy() != null ? definition.backoffPolicy().name() : "NONE");
    query.setParameter(parameter++, definition.backoffParamMs());
    query.setParameter(parameter++, definition.timeoutSec());
    query.setParameter(parameter++, definition.cronExpr());
    query.setParameter(parameter++, definition.zoneId() != null ? definition.zoneId() : "UTC");
    query.setParameter(parameter++, Timestamp.from(definition.nextFire()));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.payload(), active, ProtectedSurface.PAYLOAD_ARGS, id));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onSuccessPayload(), active, ProtectedSurface.ON_SUCCESS_PAYLOAD, id));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onFailurePayload(), active, ProtectedSurface.ON_FAILURE_PAYLOAD, id));
    query.setParameter(parameter++, definition.resourceName());
    query.setParameter(parameter++, definition.executionTarget());
    query.setParameter(parameter++, active);
    query.setParameter(parameter++, definition.misfirePolicy().action().name());
    query.setParameter(parameter++, definition.misfirePolicy().maxCatchUpExecutions());
    query.setParameter(parameter, codec.uuid(id));
    return query.executeUpdate() > 0;
  }

  @Override
  public final void commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
    for (RecurringExecutionPlan plan : plans) {
      assertClaimCurrent(plan.claim());
    }
    List<JobEntity> children = plans.stream().flatMap(plan -> plan.children().stream()).toList();
    if (!children.isEmpty()) {
      insertChildren.accept(children);
    }
    lockOccurrenceTagWrites(children, plans);
    if (!children.isEmpty()) {
      SqlRecurringTags.insertForChildren(context.em(), children, occurrenceTags, codec::uuid);
    }
    for (RecurringExecutionPlan plan : plans) {
      UUID id = plan.claim().definition().id();
      if (plan.nextFire() == null) {
        if (!archiveExhausted(id)) {
          throw new IllegalStateException("Claimed recurring master disappeared: " + id);
        }
      } else {
        advanceNextFire(id, plan.nextFire());
      }
    }
  }

  /** MySQL acquires its tag guard buckets before copying tags or archiving exhausted masters. */
  protected void lockOccurrenceTagWrites(
      List<JobEntity> children, List<RecurringExecutionPlan> plans) {}

  protected boolean archiveExhausted(UUID id) {
    return cancelRecurringAndArchive(id, ArchiveReason.EXHAUSTED);
  }

  private void assertClaimCurrent(RecurringClaim claim) {
    if (claim.token() != null
        || NativeQueries.create(context.em(), currentClaimSql)
            .setParameter(1, codec.uuid(claim.definition().id()))
            .setParameter(2, Timestamp.from(claim.definition().nextFire()))
            .getResultList()
            .isEmpty()) {
      throw new RatchetTransientStoreException("Recurring claim is stale");
    }
  }

  @Override
  public final void advanceNextFire(UUID id, Instant nextFire) {
    String sql = "UPDATE scheduler_recurring_job SET next_fire = ? WHERE id = ?";
    NativeQueries.create(context.em(), sql)
        .setParameter(1, Timestamp.from(nextFire))
        .setParameter(2, codec.uuid(id))
        .executeUpdate();
  }
}
