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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import run.ratchet.api.JobFilter;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.query.RecurringSqlQuery;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.util.JobClaimSqlSupport;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.RecurringJobRows;
import run.ratchet.store.util.RowValues;
import run.ratchet.store.util.SqlRecurringTags;

/**
 * MySQL implementation of {@link RecurringJobStore} against the dedicated {@code
 * scheduler_recurring_job} table.
 */
final class MysqlRecurringJobOperations implements RecurringJobStore {

  private static final int CANCEL_CHUNK = 500;

  // language=MySQL
  private static final String SELECT_COLUMNS =
      "id, priority, max_retries, backoff_policy, backoff_param_ms, timeout_sec, cron_expr,"
          + " zone_id, next_fire, is_paused, paused_at, payload, on_success_payload,"
          + " on_failure_payload, business_key, resource_name, execution_target, created_at,"
          + " caller_principal, encrypted_payload, misfire_policy, max_catch_up_executions";

  // language=MySQL
  private static final String ARCHIVE_SELECT_COLUMNS =
      "id, business_key, cron_expr, zone_id, execution_target, caller_principal, created_at,"
          + " archived_at, archive_reason";

  private final MysqlStoreContext ctx;
  private final MysqlBusinessKeyReservations reservations;

  private final MysqlTagOperations tags;
  private final Consumer<List<JobEntity>> insertChildren;

  MysqlRecurringJobOperations(
      MysqlStoreContext ctx,
      MysqlBusinessKeyReservations reservations,
      MysqlTagOperations tags,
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
      String eligibility = "r.is_paused = FALSE AND r.next_fire <= NOW(3)" + tagSql;
      List<RecurringJobDefinition> defs = new ArrayList<>();
      Set<UUID> selectedIds = new HashSet<>();
      int offset = 0;
      // As with ordinary claims, range discovery must not lock gaps at REPEATABLE READ.
      // Lock exact primary keys, recheck eligibility, and move past locked candidates.
      for (int page = 0; page < 16 && defs.size() < limit; page++) {
        int remaining = limit - defs.size();
        Query candidates =
            NativeQueries.create(
                ctx.em(),
                "SELECT r.id FROM scheduler_recurring_job r WHERE "
                    + eligibility
                    + " ORDER BY r.priority DESC, r.next_fire ASC, r.id ASC LIMIT ? OFFSET ?");
        int p = JobClaimSqlSupport.bindTagFilter(candidates, tagFilter, 1);
        candidates.setParameter(p++, remaining);
        candidates.setParameter(p, offset);
        List<?> ids = candidates.getResultList();
        if (ids.isEmpty()) break;
        offset += ids.size();
        String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
        Query locked =
            NativeQueries.create(
                ctx.em(),
                "SELECT "
                    + SELECT_COLUMNS
                    + " FROM scheduler_recurring_job r FORCE INDEX (PRIMARY)"
                    + " WHERE r.id IN ("
                    + placeholders
                    + ") AND "
                    + eligibility
                    + " FOR UPDATE SKIP LOCKED");
        List<UUID> order = new ArrayList<>();
        p = 1;
        for (Object id : ids) {
          UUID uuid = MysqlJobRowMapper.uuidOrNull(id);
          order.add(uuid);
          locked.setParameter(p++, UuidByteArrayConverter.toBytes(uuid));
        }
        JobClaimSqlSupport.bindTagFilter(locked, tagFilter, p);
        List<Object[]> rows = locked.getResultList();
        List<RecurringJobDefinition> pageDefs =
            rows.stream().map(MysqlRecurringJobOperations::hydrate).toList();
        for (var definition :
            JobClaimSqlSupport.reorderById(pageDefs, order, RecurringJobDefinition::id)) {
          if (selectedIds.add(definition.id())) defs.add(definition);
        }
        if (ids.size() < remaining) break;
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
    }
    Set<UUID> tagOwners = new HashSet<>();
    for (JobEntity child : children) {
      tagOwners.add(child.getId());
      if (child.getRecurringMasterId() != null) {
        tagOwners.add(child.getRecurringMasterId());
      }
    }
    for (RecurringExecutionPlan plan : plans) {
      if (plan.nextFire() == null) {
        tagOwners.add(plan.claim().definition().id());
      }
    }
    // Lock the complete set before the native copy acquires any source or target tag locks.
    tags.lockTagWrites(tagOwners);
    if (!children.isEmpty()) {
      SqlRecurringTags.insertForChildren(ctx.em(), children, tags, SqlDialectCodec.MYSQL::uuid);
    }
    for (RecurringExecutionPlan plan : plans) {
      UUID id = plan.claim().definition().id();
      if (plan.nextFire() == null) {
        if (archiveAndDeleteChunk(List.of(id), ArchiveReason.EXHAUSTED) == 0) {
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
            .setParameter(1, UuidByteArrayConverter.toBytes(claim.definition().id()))
            .setParameter(2, Timestamp.from(claim.definition().nextFire()))
            .getResultList()
            .isEmpty()) {
      throw new RatchetTransientStoreException("Recurring claim is stale");
    }
  }

  @Override
  public void advanceNextFire(UUID id, Instant nextFire) {
    // language=MySQL
    String sql = "UPDATE scheduler_recurring_job SET next_fire = ? WHERE id = ?";
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, Timestamp.from(nextFire))
        .setParameter(2, UuidByteArrayConverter.toBytes(id))
        .executeUpdate();
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<Instant> findEarliestRecurringNextFire() {
    // language=MySQL
    String sql = "SELECT MIN(next_fire) FROM scheduler_recurring_job WHERE is_paused = FALSE";
    List<?> rows = NativeQueries.create(ctx.em(), sql).getResultList();
    if (rows.isEmpty() || rows.get(0) == null) {
      return Optional.empty();
    }
    Instant nf = RowValues.instantOrNull(rows.get(0));
    return Optional.ofNullable(nf);
  }

  @Override
  public boolean pauseRecurring(UUID id) {
    // language=MySQL
    String sql =
        "UPDATE scheduler_recurring_job SET is_paused = TRUE, paused_at = NOW(3)"
            + " WHERE id = ? AND is_paused = FALSE";
    return NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .executeUpdate()
        > 0;
  }

  @Override
  public boolean resumeRecurring(UUID id) {
    // language=MySQL
    String sql =
        "UPDATE scheduler_recurring_job SET is_paused = FALSE, paused_at = NULL"
            + " WHERE id = ? AND is_paused = TRUE";
    return NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .executeUpdate()
        > 0;
  }

  @Override
  public boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
    return archiveAndDelete(List.of(id), reason) > 0;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
    // language=MySQL
    String sql =
        "SELECT " + ARCHIVE_SELECT_COLUMNS + " FROM scheduler_recurring_job_archive WHERE id = ?";
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(RecurringJobRows.hydrateArchived(rows.get(0)));
  }

  @Override
  public int cancelOrphanedRecurringAnnotationJobs(
      Set<String> knownBusinessKeys, Instant nodeStartTime) {
    // language=MySQL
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
    List<UUID> ids = new ArrayList<>(raw.size());
    for (Object id : raw) {
      ids.add(MysqlJobRowMapper.uuidOrNull(id));
    }
    return archiveAndDelete(ids, ArchiveReason.CANCELED);
  }

  @Override
  public int cancelRecurringJobsByTag(String tag) {
    // language=MySQL
    String sql =
        "SELECT r.id FROM scheduler_recurring_job r"
            + " JOIN scheduler_job_tag t ON t.job_id = r.id"
            + " WHERE t.tag = ?";
    @SuppressWarnings("unchecked")
    List<Object> raw = NativeQueries.create(ctx.em(), sql).setParameter(1, tag).getResultList();
    List<UUID> ids = new ArrayList<>(raw.size());
    for (Object id : raw) {
      ids.add(MysqlJobRowMapper.uuidOrNull(id));
    }
    return archiveAndDelete(ids, ArchiveReason.CANCELED);
  }

  @Override
  @SuppressWarnings("unchecked")
  public int cancelRecurringJobsByApplicationTag(String tag, UnaryOperator<String> normalize) {
    String normalized = normalize.apply(tag);
    if (normalized == null) {
      return 0;
    }
    // Historical recurring tags were written as supplied. The old collation matched mixed case.
    // Only the application bulk-cancel operation folds them. Raw SPI lookups remain exact.
    String sql =
        "SELECT r.id, t.tag FROM scheduler_recurring_job r"
            + " JOIN scheduler_job_tag t ON t.job_id = r.id";
    List<UUID> ids;
    try (Stream<Object[]> rows = NativeQueries.create(ctx.em(), sql).getResultStream()) {
      ids =
          rows.filter(row -> normalized.equals(normalize.apply((String) row[1])))
              .map(row -> MysqlJobRowMapper.uuidOrNull(row[0]))
              .distinct()
              .toList();
    }
    return archiveAndDelete(ids, ArchiveReason.CANCELED);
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
    // language=MySQL
    String sql =
        "SELECT id FROM scheduler_recurring_job WHERE business_key IN (" + placeholders + ")";
    Query q = NativeQueries.create(ctx.em(), sql);
    int p = 1;
    for (String key : businessKeys) {
      q.setParameter(p++, key);
    }
    @SuppressWarnings("unchecked")
    List<Object> raw = q.getResultList();
    List<UUID> ids = new ArrayList<>(raw.size());
    for (Object id : raw) {
      ids.add(MysqlJobRowMapper.uuidOrNull(id));
    }
    return archiveAndDelete(ids, ArchiveReason.CANCELED);
  }

  @Override
  public UUID createRecurring(RecurringJobDefinition d) {
    // language=MySQL
    String sql =
        "INSERT INTO scheduler_recurring_job ("
            + "id, priority, max_retries, backoff_policy, backoff_param_ms, timeout_sec,"
            + " cron_expr, zone_id, next_fire, is_paused, paused_at, payload,"
            + " on_success_payload, on_failure_payload, business_key, resource_name,"
            + " execution_target, created_at, caller_principal, encrypted_payload,"
            + " misfire_policy, max_catch_up_executions)"
            + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS JSON),"
            + " CAST(? AS JSON), CAST(? AS JSON), ?, ?, ?, ?, ?, ?, ?, ?)";
    Instant created = d.createdAt() != null ? d.createdAt() : Instant.now();
    boolean active = JobEncryption.activeFor(d.encryptedPayload());
    Query q = NativeQueries.create(ctx.em(), sql);
    int i = 1;
    q.setParameter(i++, UuidByteArrayConverter.toBytes(d.id()));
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
            d.businessKey(), d.id(), MysqlBusinessKeyReservations.OWNER_TABLE_RECURRING);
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
    // language=MySQL
    String sql =
        "UPDATE scheduler_recurring_job SET"
            + " priority = ?, max_retries = ?, backoff_policy = ?, backoff_param_ms = ?,"
            + " timeout_sec = ?, cron_expr = ?, zone_id = ?, next_fire = ?,"
            + " payload = CAST(? AS JSON),"
            + " on_success_payload = CAST(? AS JSON), on_failure_payload = CAST(? AS JSON),"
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
    q.setParameter(i, UuidByteArrayConverter.toBytes(id));
    return q.executeUpdate() > 0;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<RecurringJobDefinition> getRecurring(UUID id) {
    // language=MySQL
    String sql = "SELECT " + SELECT_COLUMNS + " FROM scheduler_recurring_job WHERE id = ?";
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(hydrate(rows.get(0)));
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey) {
    // language=MySQL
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
    // language=MySQL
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
        RecurringSqlQuery.Dialect.MYSQL,
        SqlDialectCodec.MYSQL::uuid,
        MysqlRecurringJobOperations::hydrate);
  }

  @Override
  public long countRecurring(JobFilter filter) {
    return RecurringSqlQuery.count(
        ctx.em(), filter, RecurringSqlQuery.Dialect.MYSQL, SqlDialectCodec.MYSQL::uuid);
  }

  private int archiveAndDelete(List<UUID> ids, ArchiveReason reason) {
    if (ids.isEmpty()) {
      return 0;
    }
    tags.lockTagWrites(ids);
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
    // Lock each live master while checking for an archive of that exact id. A concurrent
    // cancellation waits for the owner and then finds its live row gone.
    // language=MySQL
    String archiveSql =
        """
        INSERT INTO scheduler_recurring_job_archive (
          id, cron_expr, zone_id, payload, on_success_payload, on_failure_payload,
          business_key, execution_target, created_at, caller_principal, archived_at, archive_reason)
        SELECT r.id, r.cron_expr, r.zone_id, r.payload, r.on_success_payload, r.on_failure_payload,
               r.business_key, r.execution_target, r.created_at, r.caller_principal, NOW(3), ?
        FROM scheduler_recurring_job r
        LEFT JOIN scheduler_recurring_job_archive a ON a.id = r.id
        WHERE r.id IN (%s) AND a.id IS NULL
        FOR UPDATE OF r
        """
            .formatted(placeholders);
    Query archiveQ = NativeQueries.create(ctx.em(), archiveSql);
    int p = 1;
    archiveQ.setParameter(p++, reason.name());
    for (UUID id : ids) {
      archiveQ.setParameter(p++, UuidByteArrayConverter.toBytes(id));
    }
    archiveQ.executeUpdate();

    // 2. Delete bkres rows owned by these recurring masters.
    reservations.deleteReservationsByOwners(ids);

    // 3. Delete recurring-master tag rows. scheduler_job_tag.job_id is polymorphic since
    // fk_job_tag_job was dropped; the SQL FK no longer cascades, so cancel must explicitly drop
    // the rows or they'd outlive the master row.
    // language=MySQL
    String tagDeleteSql = "DELETE FROM scheduler_job_tag WHERE job_id IN (" + placeholders + ")";
    Query tagDeleteQ = NativeQueries.create(ctx.em(), tagDeleteSql);
    int tp = 1;
    for (UUID id : ids) {
      tagDeleteQ.setParameter(tp++, UuidByteArrayConverter.toBytes(id));
    }
    tagDeleteQ.executeUpdate();

    // 4. Delete live rows.
    // language=MySQL
    String deleteSql = "DELETE FROM scheduler_recurring_job WHERE id IN (" + placeholders + ")";
    Query deleteQ = NativeQueries.create(ctx.em(), deleteSql);
    p = 1;
    for (UUID id : ids) {
      deleteQ.setParameter(p++, UuidByteArrayConverter.toBytes(id));
    }
    return deleteQ.executeUpdate();
  }

  private static RecurringJobDefinition hydrate(Object[] row) {
    return RecurringJobRows.hydrate(row);
  }
}
