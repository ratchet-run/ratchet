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
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import run.ratchet.api.JobFilter;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.query.RecurringSqlQuery;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.RecurringJobRows;
import run.ratchet.store.util.RowValues;
import run.ratchet.store.util.SqlRecurringTags;

/**
 * Reads and updates recurring masters and commits their occurrences in the caller's transaction.
 */
public abstract class SqlRecurringJobOperations implements RecurringJobStore {
  private static final int ARCHIVE_CHUNK_SIZE = 500;
  private static final String ARCHIVED_BY_ID =
      "SELECT id, business_key, cron_expr, zone_id, execution_target, caller_principal, created_at,"
          + " archived_at, archive_reason FROM scheduler_recurring_job_archive WHERE id = ?";

  private final AbstractSqlStoreContext context;
  private final SqlDialectCodec codec;
  private final String insertSql;
  private final String updateSql;
  private final BiConsumer<String, UUID> reserveBusinessKey;

  private final Consumer<List<JobEntity>> insertChildren;
  private final TagStore occurrenceTags;
  private final String currentClaimSql;
  private final String selectColumns;
  private final RecurringSqlQuery.Dialect queryDialect;
  private final String listAllSql;
  private final String byIdSql;
  private final String byBusinessKeySql;
  private final String earliestFireSql;
  private final String pauseSql;
  private final String resumeSql;

  protected SqlRecurringJobOperations(
      AbstractSqlStoreContext context,
      SqlDialectCodec codec,
      String selectColumns,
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
    String paused = codec == SqlDialectCodec.SQLSERVER ? "1" : "TRUE";
    String unpaused = codec == SqlDialectCodec.SQLSERVER ? "0" : "FALSE";
    this.selectColumns = selectColumns;
    queryDialect =
        switch (codec) {
          case MYSQL -> RecurringSqlQuery.Dialect.MYSQL;
          case POSTGRESQL -> RecurringSqlQuery.Dialect.POSTGRESQL;
          case ORACLE -> RecurringSqlQuery.Dialect.ORACLE;
          case SQLSERVER -> RecurringSqlQuery.Dialect.SQLSERVER;
        };
    listAllSql = "SELECT " + selectColumns + " FROM scheduler_recurring_job";
    byIdSql = listAllSql + " WHERE id = ?";
    String businessKeyRow = selectColumns + " FROM scheduler_recurring_job WHERE business_key = ?";
    byBusinessKeySql =
        switch (codec) {
          case MYSQL, POSTGRESQL -> "SELECT " + businessKeyRow + " LIMIT 1";
          case ORACLE -> "SELECT " + businessKeyRow + " FETCH FIRST 1 ROWS ONLY";
          case SQLSERVER -> "SELECT TOP 1 " + businessKeyRow;
        };
    earliestFireSql =
        "SELECT MIN(next_fire) FROM scheduler_recurring_job WHERE is_paused = " + unpaused;
    pauseSql =
        "UPDATE scheduler_recurring_job SET is_paused = "
            + paused
            + ", paused_at = "
            + codec.currentTimeSql()
            + " WHERE id = ? AND is_paused = "
            + unpaused;
    resumeSql =
        "UPDATE scheduler_recurring_job SET is_paused = "
            + unpaused
            + ", paused_at = NULL"
            + " WHERE id = ? AND is_paused = "
            + paused;
    this.currentClaimSql =
        codec.lockSqlWhere(
            "scheduler_recurring_job",
            "id = ? AND next_fire = ? AND is_paused = "
                + (codec == SqlDialectCodec.SQLSERVER ? "0" : "FALSE"),
            "id");
  }

  @Override
  @SuppressWarnings("unchecked")
  public final List<RecurringJobDefinition> listAll() {
    List<Object[]> rows = NativeQueries.create(context.em(), listAllSql).getResultList();
    List<RecurringJobDefinition> definitions = new ArrayList<>(rows.size());
    for (Object[] row : rows) {
      definitions.add(RecurringJobRows.hydrate(row));
    }
    return definitions;
  }

  @Override
  public final List<RecurringJobDefinition> searchRecurring(
      JobFilter filter, int limit, int offset) {
    return RecurringSqlQuery.search(
        context.em(),
        selectColumns,
        filter,
        limit,
        offset,
        queryDialect,
        codec::uuid,
        RecurringJobRows::hydrate);
  }

  @Override
  public final long countRecurring(JobFilter filter) {
    return RecurringSqlQuery.count(context.em(), filter, queryDialect, codec::uuid);
  }

  @Override
  public final Optional<RecurringJobDefinition> getRecurring(UUID id) {
    return findFirst(byIdSql, codec.uuid(id), RecurringJobRows::hydrate);
  }

  @Override
  public final Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey) {
    return findFirst(byBusinessKeySql, businessKey, RecurringJobRows::hydrate);
  }

  @Override
  public final Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
    return findFirst(ARCHIVED_BY_ID, codec.uuid(id), RecurringJobRows::hydrateArchived);
  }

  @SuppressWarnings("unchecked")
  private <T> Optional<T> findFirst(String sql, Object key, Function<Object[], T> hydrate) {
    List<Object[]> rows =
        NativeQueries.create(context.em(), sql).setParameter(1, key).getResultList();
    return rows.isEmpty() ? Optional.empty() : Optional.of(hydrate.apply(rows.get(0)));
  }

  @Override
  public final Optional<Instant> findEarliestRecurringNextFire() {
    List<?> rows = NativeQueries.create(context.em(), earliestFireSql).getResultList();
    if (rows.isEmpty() || rows.get(0) == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(earliestFireInstant(rows.get(0)));
  }

  protected Instant earliestFireInstant(Object value) {
    return RowValues.instantOrNull(value);
  }

  @Override
  public final boolean pauseRecurring(UUID id) {
    return updatePauseState(pauseSql, id);
  }

  @Override
  public final boolean resumeRecurring(UUID id) {
    return updatePauseState(resumeSql, id);
  }

  private boolean updatePauseState(String sql, UUID id) {
    return NativeQueries.create(context.em(), sql).setParameter(1, codec.uuid(id)).executeUpdate()
        > 0;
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

  @Override
  public final boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
    return archiveAndDelete(List.of(id), reason) > 0;
  }

  @Override
  public final boolean cancelRecurringJobByBusinessKey(String businessKey) {
    return cancelRecurringJobsByBusinessKeys(Set.of(businessKey)) > 0;
  }

  protected final int archiveAndDelete(List<UUID> ids, ArchiveReason reason) {
    if (ids.isEmpty()) {
      return 0;
    }
    lockArchiveCandidates(ids);
    int total = 0;
    for (int start = 0; start < ids.size(); start += ARCHIVE_CHUNK_SIZE) {
      total +=
          archiveAndDeleteChunk(
              ids.subList(start, Math.min(start + ARCHIVE_CHUNK_SIZE, ids.size())), reason);
    }
    return total;
  }

  /** MySQL takes its tag-write guards for all candidates before archiving the first chunk. */
  protected void lockArchiveCandidates(List<UUID> ids) {}

  protected abstract int archiveAndDeleteChunk(List<UUID> ids, ArchiveReason reason);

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
