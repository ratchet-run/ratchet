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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import run.ratchet.api.JobFilter;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.query.RecurringSqlQuery;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.util.JobClaimSqlSupport;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.RecurringJobRows;
import run.ratchet.store.util.SqlRecurringTags;

/**
 * PostgreSQL implementation of {@link RecurringJobStore} against the dedicated {@code
 * scheduler_recurring_job} table.
 */
final class PostgresqlRecurringJobOperations implements RecurringJobStore {

  private static final int CANCEL_CHUNK = 500;

  // language=PostgreSQL
  private static final String SELECT_COLUMNS =
      "id, priority, max_retries, backoff_policy, backoff_param_ms, timeout_sec, cron_expr,"
          + " zone_id, next_fire, is_paused, paused_at, payload::text,"
          + " on_success_payload::text, on_failure_payload::text, business_key, resource_name,"
          + " execution_target, created_at, caller_principal, encrypted_payload,"
          + " misfire_policy, max_catch_up_executions";

  // language=PostgreSQL
  private static final String ARCHIVE_SELECT_COLUMNS =
      "id, business_key, cron_expr, zone_id, execution_target, caller_principal, created_at,"
          + " archived_at, archive_reason";

  private final PostgresqlStoreContext ctx;
  private final PostgresqlBusinessKeyReservations reservations;

  private final TagStore tags;
  private final Consumer<List<JobEntity>> insertChildren;

  PostgresqlRecurringJobOperations(
      PostgresqlStoreContext ctx,
      PostgresqlBusinessKeyReservations reservations,
      TagStore tags,
      Consumer<List<JobEntity>> insertChildren) {
    this.ctx = ctx;
    this.reservations = reservations;
    this.tags = tags;
    this.insertChildren = Objects.requireNonNull(insertChildren, "insertChildren");
  }

  @Override
  @SuppressWarnings({"unchecked", "SqlSourceToSinkFlow"})
  public List<RecurringJobDefinition> claimDueRecurring(
      int limit, String nodeId, NodeTagFilter tagFilter) {
    if (limit <= 0) {
      return List.of();
    }
    try {
      String tagSql = JobClaimSqlSupport.buildTagFilterSql(tagFilter, "r", "id");
      // language=PostgreSQL
      String sql =
          "SELECT "
              + SELECT_COLUMNS
              + " FROM scheduler_recurring_job r"
              + " WHERE r.is_paused = FALSE"
              + " AND r.next_fire <= statement_timestamp()"
              + tagSql
              + " ORDER BY r.priority DESC, r.next_fire ASC, r.id ASC"
              + " LIMIT ? FOR UPDATE OF r SKIP LOCKED";
      Query q = NativeQueries.create(ctx.em(), sql);
      int p = 1;
      p = JobClaimSqlSupport.bindTagFilter(q, tagFilter, p);
      q.setParameter(p, limit);
      List<Object[]> rows = q.getResultList();
      List<RecurringJobDefinition> defs = new ArrayList<>(rows.size());
      for (Object[] row : rows) {
        defs.add(hydrate(row));
      }
      return defs;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("claim recurring (new)", e);
    }
  }

  @Override
  public void commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
    for (RecurringExecutionPlan plan : plans) {
      assertClaimCurrent(plan.claim());
    }
    List<JobEntity> children = plans.stream().flatMap(plan -> plan.children().stream()).toList();
    if (!children.isEmpty()) {
      insertChildren.accept(children);
      SqlRecurringTags.insertForChildren(
          ctx.em(), children, tags, SqlDialectCodec.POSTGRESQL::uuid);
    }
    for (RecurringExecutionPlan plan : plans) {
      UUID id = plan.claim().definition().id();
      if (plan.nextFire() == null) {
        if (!cancelRecurringAndArchive(id, RecurringJobStore.ArchiveReason.EXHAUSTED)) {
          throw new IllegalStateException("Claimed recurring master disappeared: " + id);
        }
      } else {
        advanceNextFire(id, plan.nextFire());
      }
    }
  }

  private void assertClaimCurrent(RecurringClaim claim) {
    if (claim.token() != null
        || NativeQueries.create(
                ctx.em(),
                "SELECT id FROM scheduler_recurring_job WHERE id = ? AND next_fire = ? AND is_paused = FALSE FOR UPDATE")
            .setParameter(1, claim.definition().id())
            .setParameter(2, Timestamp.from(claim.definition().nextFire()))
            .getResultList()
            .isEmpty()) {
      throw new RatchetTransientStoreException("Recurring claim is stale");
    }
  }

  @Override
  public void advanceNextFire(UUID id, Instant nextFire) {
    // language=PostgreSQL
    String sql = "UPDATE scheduler_recurring_job SET next_fire = ? WHERE id = ?";
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, Timestamp.from(nextFire))
        .setParameter(2, id)
        .executeUpdate();
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<Instant> findEarliestRecurringNextFire() {
    // language=PostgreSQL
    String sql = "SELECT MIN(next_fire) FROM scheduler_recurring_job WHERE is_paused = FALSE";
    List<?> rows = NativeQueries.create(ctx.em(), sql).getResultList();
    if (rows.isEmpty() || rows.get(0) == null) {
      return Optional.empty();
    }
    Object v = rows.get(0);
    if (v instanceof Timestamp ts) {
      return Optional.of(ts.toInstant());
    }
    if (v instanceof Instant inst) {
      return Optional.of(inst);
    }
    return Optional.empty();
  }

  @Override
  public boolean pauseRecurring(UUID id) {
    // language=PostgreSQL
    String sql =
        "UPDATE scheduler_recurring_job SET is_paused = TRUE, paused_at = statement_timestamp()"
            + " WHERE id = ? AND is_paused = FALSE";
    return NativeQueries.create(ctx.em(), sql).setParameter(1, id).executeUpdate() > 0;
  }

  @Override
  public boolean resumeRecurring(UUID id) {
    // language=PostgreSQL
    String sql =
        "UPDATE scheduler_recurring_job SET is_paused = FALSE, paused_at = NULL"
            + " WHERE id = ? AND is_paused = TRUE";
    return NativeQueries.create(ctx.em(), sql).setParameter(1, id).executeUpdate() > 0;
  }

  @Override
  public boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
    return archiveAndDelete(List.of(id), reason) > 0;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
    // language=PostgreSQL
    String sql =
        "SELECT " + ARCHIVE_SELECT_COLUMNS + " FROM scheduler_recurring_job_archive WHERE id = ?";
    List<Object[]> rows = NativeQueries.create(ctx.em(), sql).setParameter(1, id).getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(RecurringJobRows.hydrateArchived(rows.get(0)));
  }

  @Override
  public int cancelOrphanedRecurringAnnotationJobs(
      Set<String> knownBusinessKeys, Instant nodeStartTime) {
    // language=PostgreSQL
    String baseSql =
        """
        SELECT r.id FROM scheduler_recurring_job r
        WHERE r.business_key IS NOT NULL AND r.created_at < ?
          AND EXISTS (SELECT 1 FROM scheduler_job_tag t WHERE t.job_id = r.id AND t.tag = ?)
        """;
    String suffix =
        knownBusinessKeys.isEmpty()
            ? ""
            : " AND r.business_key NOT IN ("
                + String.join(",", Collections.nCopies(knownBusinessKeys.size(), "?"))
                + ")";
    Query q = NativeQueries.create(ctx.em(), baseSql + suffix);
    int p = 1;
    q.setParameter(p++, Timestamp.from(nodeStartTime));
    q.setParameter(p++, RecurringJobStore.ANNOTATION_TAG);
    for (String key : knownBusinessKeys) {
      q.setParameter(p++, key);
    }
    @SuppressWarnings("unchecked")
    List<Object> raw = q.getResultList();
    List<UUID> ids = toUuids(raw);
    return archiveAndDelete(ids, ArchiveReason.CANCELED);
  }

  @Override
  public int cancelRecurringJobsByTag(String tag) {
    // language=PostgreSQL
    String sql =
        "SELECT r.id FROM scheduler_recurring_job r"
            + " JOIN scheduler_job_tag t ON t.job_id = r.id"
            + " WHERE t.tag = ?";
    @SuppressWarnings("unchecked")
    List<Object> raw = NativeQueries.create(ctx.em(), sql).setParameter(1, tag).getResultList();
    return archiveAndDelete(toUuids(raw), ArchiveReason.CANCELED);
  }

  @Override
  public boolean cancelRecurringJobByBusinessKey(String businessKey) {
    return cancelRecurringJobsByBusinessKeys(Set.of(businessKey)) > 0;
  }

  @Override
  public int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys) {
    if (businessKeys.isEmpty()) {
      return 0;
    }
    String placeholders = String.join(",", Collections.nCopies(businessKeys.size(), "?"));
    // language=PostgreSQL
    String sql =
        "SELECT id FROM scheduler_recurring_job WHERE business_key IN (" + placeholders + ")";
    Query q = NativeQueries.create(ctx.em(), sql);
    int p = 1;
    for (String key : businessKeys) {
      q.setParameter(p++, key);
    }
    @SuppressWarnings("unchecked")
    List<Object> raw = q.getResultList();
    return archiveAndDelete(toUuids(raw), ArchiveReason.CANCELED);
  }

  @Override
  public UUID createRecurring(RecurringJobDefinition d) {
    // language=PostgreSQL
    String sql =
        "INSERT INTO scheduler_recurring_job ("
            + "id, priority, max_retries, backoff_policy, backoff_param_ms, timeout_sec,"
            + " cron_expr, zone_id, next_fire, is_paused, paused_at, payload,"
            + " on_success_payload, on_failure_payload, business_key, resource_name,"
            + " execution_target, created_at, caller_principal, encrypted_payload,"
            + " misfire_policy, max_catch_up_executions)"
            + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSONB),"
            + " CAST(? AS JSONB), CAST(? AS JSONB), ?, ?, ?, ?, ?, ?, ?, ?)";
    Instant created = d.createdAt() != null ? d.createdAt() : Instant.now();
    boolean active = JobEncryption.activeFor(d.encryptedPayload());
    Query q = NativeQueries.create(ctx.em(), sql);
    int i = 1;
    q.setParameter(i++, d.id());
    q.setParameter(i++, d.priority());
    q.setParameter(i++, d.maxRetries());
    q.setParameter(i++, d.backoffPolicy() != null ? d.backoffPolicy().name() : "NONE");
    q.setParameter(i++, d.backoffParamMs());
    q.setParameter(i++, d.timeoutSec());
    q.setParameter(i++, d.cronExpr());
    q.setParameter(i++, d.zoneId() != null ? d.zoneId() : "UTC");
    q.setParameter(i++, Timestamp.from(d.nextFire()));
    q.setParameter(i++, d.paused());
    q.setParameter(i++, d.pausedAt() != null ? Timestamp.from(d.pausedAt()) : null);
    q.setParameter(
        i++,
        RecurringJobRows.encryptPayloadColumn(
            d.payload(), active, ProtectedSurface.PAYLOAD_ARGS, d.id()));
    q.setParameter(
        i++,
        RecurringJobRows.encryptPayloadColumn(
            d.onSuccessPayload(), active, ProtectedSurface.ON_SUCCESS_PAYLOAD, d.id()));
    q.setParameter(
        i++,
        RecurringJobRows.encryptPayloadColumn(
            d.onFailurePayload(), active, ProtectedSurface.ON_FAILURE_PAYLOAD, d.id()));
    q.setParameter(i++, d.businessKey());
    q.setParameter(i++, d.resourceName());
    q.setParameter(i++, d.executionTarget());
    q.setParameter(i++, Timestamp.from(created));
    q.setParameter(i++, d.callerPrincipal());
    q.setParameter(i++, active);
    q.setParameter(i++, d.misfirePolicy().action().name());
    q.setParameter(i, d.misfirePolicy().maxCatchUpExecutions());
    try {
      q.executeUpdate();
      if (d.businessKey() != null) {
        reservations.insertReservation(
            d.businessKey(), d.id(), PostgresqlBusinessKeyReservations.OWNER_TABLE_RECURRING);
      }
    } catch (RuntimeException e) {
      if (ctx.constraintDetector().isDuplicateBusinessKey(e)) {
        throw new RatchetTransientStoreException(
            "Active business key in use for recurring master " + d.id(), e);
      }
      throw e;
    }
    return d.id();
  }

  @Override
  public boolean updateRecurring(UUID id, RecurringJobDefinition d) {
    // language=PostgreSQL
    String sql =
        "UPDATE scheduler_recurring_job SET"
            + " priority = ?, max_retries = ?, backoff_policy = ?, backoff_param_ms = ?,"
            + " timeout_sec = ?, cron_expr = ?, zone_id = ?, next_fire = ?,"
            + " payload = CAST(? AS JSONB),"
            + " on_success_payload = CAST(? AS JSONB), on_failure_payload = CAST(? AS JSONB),"
            + " resource_name = ?, execution_target = ?, encrypted_payload = ?,"
            + " misfire_policy = ?, max_catch_up_executions = ?"
            + " WHERE id = ?";
    boolean active = JobEncryption.activeFor(d.encryptedPayload());
    Query q = NativeQueries.create(ctx.em(), sql);
    int i = 1;
    q.setParameter(i++, d.priority());
    q.setParameter(i++, d.maxRetries());
    q.setParameter(i++, d.backoffPolicy() != null ? d.backoffPolicy().name() : "NONE");
    q.setParameter(i++, d.backoffParamMs());
    q.setParameter(i++, d.timeoutSec());
    q.setParameter(i++, d.cronExpr());
    q.setParameter(i++, d.zoneId() != null ? d.zoneId() : "UTC");
    q.setParameter(i++, Timestamp.from(d.nextFire()));
    q.setParameter(
        i++,
        RecurringJobRows.encryptPayloadColumn(
            d.payload(), active, ProtectedSurface.PAYLOAD_ARGS, id));
    q.setParameter(
        i++,
        RecurringJobRows.encryptPayloadColumn(
            d.onSuccessPayload(), active, ProtectedSurface.ON_SUCCESS_PAYLOAD, id));
    q.setParameter(
        i++,
        RecurringJobRows.encryptPayloadColumn(
            d.onFailurePayload(), active, ProtectedSurface.ON_FAILURE_PAYLOAD, id));
    q.setParameter(i++, d.resourceName());
    q.setParameter(i++, d.executionTarget());
    q.setParameter(i++, active);
    q.setParameter(i++, d.misfirePolicy().action().name());
    q.setParameter(i++, d.misfirePolicy().maxCatchUpExecutions());
    q.setParameter(i, id);
    return q.executeUpdate() > 0;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<RecurringJobDefinition> getRecurring(UUID id) {
    // language=PostgreSQL
    String sql = "SELECT " + SELECT_COLUMNS + " FROM scheduler_recurring_job WHERE id = ?";
    List<Object[]> rows = NativeQueries.create(ctx.em(), sql).setParameter(1, id).getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(hydrate(rows.get(0)));
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey) {
    // language=PostgreSQL
    String sql =
        "SELECT " + SELECT_COLUMNS + " FROM scheduler_recurring_job WHERE business_key = ? LIMIT 1";
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), sql).setParameter(1, businessKey).getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(hydrate(rows.get(0)));
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<RecurringJobDefinition> listAll() {
    // language=PostgreSQL
    String sql = "SELECT " + SELECT_COLUMNS + " FROM scheduler_recurring_job";
    List<Object[]> rows = NativeQueries.create(ctx.em(), sql).getResultList();
    List<RecurringJobDefinition> defs = new ArrayList<>(rows.size());
    for (Object[] row : rows) {
      defs.add(hydrate(row));
    }
    return defs;
  }

  @Override
  public List<RecurringJobDefinition> searchRecurring(JobFilter filter, int limit, int offset) {
    return RecurringSqlQuery.search(
        ctx.em(),
        SELECT_COLUMNS,
        filter,
        limit,
        offset,
        RecurringSqlQuery.Dialect.POSTGRESQL,
        SqlDialectCodec.POSTGRESQL::uuid,
        PostgresqlRecurringJobOperations::hydrate);
  }

  @Override
  public long countRecurring(JobFilter filter) {
    return RecurringSqlQuery.count(
        ctx.em(), filter, RecurringSqlQuery.Dialect.POSTGRESQL, SqlDialectCodec.POSTGRESQL::uuid);
  }

  private int archiveAndDelete(List<UUID> ids, ArchiveReason reason) {
    if (ids.isEmpty()) {
      return 0;
    }
    int total = 0;
    for (int start = 0; start < ids.size(); start += CANCEL_CHUNK) {
      total +=
          archiveAndDeleteChunk(
              ids.subList(start, Math.min(start + CANCEL_CHUNK, ids.size())), reason);
    }
    return total;
  }

  private int archiveAndDeleteChunk(List<UUID> ids, ArchiveReason reason) {
    String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
    // language=PostgreSQL
    // ON CONFLICT DO NOTHING keeps cancel idempotent under concurrent cancels for the same id:
    // the loser of the race no-ops on the archive insert instead of throwing a PK violation,
    // and the DELETE below is naturally idempotent.
    String archiveSql =
        "INSERT INTO scheduler_recurring_job_archive ("
            + "id, cron_expr, zone_id, payload, on_success_payload, on_failure_payload,"
            + " business_key, execution_target, created_at, caller_principal, archived_at,"
            + " archive_reason)"
            + " SELECT id, cron_expr, zone_id, payload, on_success_payload,"
            + " on_failure_payload, business_key, execution_target, created_at, caller_principal,"
            + " statement_timestamp(), ?"
            + " FROM scheduler_recurring_job WHERE id IN ("
            + placeholders
            + ")"
            + " ON CONFLICT (id) DO NOTHING";
    Query archiveQ = NativeQueries.create(ctx.em(), archiveSql);
    int p = 1;
    archiveQ.setParameter(p++, reason.name());
    for (UUID id : ids) {
      archiveQ.setParameter(p++, id);
    }
    archiveQ.executeUpdate();

    reservations.deleteReservationsByOwners(ids);

    // scheduler_job_tag.job_id is polymorphic since fk_job_tag_job was dropped; cancel must
    // delete recurring master tag rows explicitly so they don't outlive the master row.
    // language=PostgreSQL
    String tagDeleteSql = "DELETE FROM scheduler_job_tag WHERE job_id IN (" + placeholders + ")";
    Query tagDeleteQ = NativeQueries.create(ctx.em(), tagDeleteSql);
    int tp = 1;
    for (UUID id : ids) {
      tagDeleteQ.setParameter(tp++, id);
    }
    tagDeleteQ.executeUpdate();

    // language=PostgreSQL
    String deleteSql = "DELETE FROM scheduler_recurring_job WHERE id IN (" + placeholders + ")";
    Query deleteQ = NativeQueries.create(ctx.em(), deleteSql);
    p = 1;
    for (UUID id : ids) {
      deleteQ.setParameter(p++, id);
    }
    return deleteQ.executeUpdate();
  }

  private static List<UUID> toUuids(List<Object> raw) {
    List<UUID> ids = new ArrayList<>(raw.size());
    for (Object id : raw) {
      if (id instanceof UUID u) {
        ids.add(u);
      } else if (id != null) {
        ids.add(UUID.fromString(id.toString()));
      }
    }
    return ids;
  }

  private static RecurringJobDefinition hydrate(Object[] row) {
    return RecurringJobRows.hydrate(row);
  }
}
