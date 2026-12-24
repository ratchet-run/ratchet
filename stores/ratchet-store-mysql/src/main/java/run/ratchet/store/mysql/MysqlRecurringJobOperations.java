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

import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_RECURRING;

import jakarta.persistence.Query;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlRecurringJobOperations;

/**
 * MySQL implementation of {@link RecurringJobStore} against the dedicated {@code
 * scheduler_recurring_job} table.
 */
final class MysqlRecurringJobOperations extends SqlRecurringJobOperations {

  // language=MySQL
  private static final String SELECT_COLUMNS =
      """
      id, priority, max_retries, backoff_policy, backoff_param_ms, timeout_sec, cron_expr,
      zone_id, next_fire, is_paused, paused_at, payload, on_success_payload,
      on_failure_payload, business_key, resource_name, execution_target, created_at,
      caller_principal, encrypted_payload, misfire_policy, max_catch_up_executions,
      overlap_policy
      """;

  // language=MySQL
  private static final String INSERT_DEFINITION =
      """
      INSERT INTO scheduler_recurring_job (
        id, priority, max_retries, backoff_policy, backoff_param_ms, timeout_sec, cron_expr,
        zone_id, next_fire, is_paused, paused_at, payload, on_success_payload,
        on_failure_payload, business_key, resource_name, execution_target, created_at,
        caller_principal, encrypted_payload, misfire_policy, max_catch_up_executions,
        overlap_policy)
      VALUES (
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      """;

  // language=MySQL
  private static final String UPDATE_DEFINITION =
      """
      UPDATE scheduler_recurring_job SET
        priority = ?, max_retries = ?, backoff_policy = ?, backoff_param_ms = ?,
        timeout_sec = ?,
        next_fire = CASE WHEN cron_expr = ? AND zone_id = ? THEN next_fire ELSE ? END,
        cron_expr = ?, zone_id = ?,
        payload = ?, on_success_payload = ?, on_failure_payload = ?,
        resource_name = ?, execution_target = ?, encrypted_payload = ?, misfire_policy = ?,
        max_catch_up_executions = ?, overlap_policy = ?
      WHERE id = ?
      """;

  private final MysqlStoreContext ctx;
  private final MysqlBusinessKeyReservations reservations;

  private final MysqlTagOperations tags;

  MysqlRecurringJobOperations(
      MysqlStoreContext ctx,
      MysqlBusinessKeyReservations reservations,
      MysqlTagOperations tags,
      Consumer<List<JobEntity>> insertChildren) {
    super(
        ctx,
        SqlDialectCodec.MYSQL,
        SELECT_COLUMNS,
        INSERT_DEFINITION,
        UPDATE_DEFINITION,
        (key, id) ->
            reservations.insertReservation(
                key, id, MysqlBusinessKeyReservations.OWNER_TABLE_RECURRING),
        tags,
        insertChildren);
    this.ctx = ctx;
    this.reservations = reservations;
    this.tags = tags;
  }

  @Override
  protected DuePage lockDue(int limit, DueFilter filter, RecurringScanPosition after) {
    // As with ordinary claims, range discovery must not lock gaps at REPEATABLE READ.
    // Lock exact primary keys, recheck eligibility, and move past locked candidates.
    return discoverAndLock(
        limit,
        filter,
        after,
        "r.is_paused = FALSE AND r.next_fire <= NOW(3)",
        "LIMIT ?",
        "FORCE INDEX (PRIMARY)");
  }

  @Override
  protected void lockOccurrenceTagWrites(
      List<JobEntity> children, List<RecurringExecutionPlan> plans) {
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
  }

  @Override
  protected boolean archiveExhausted(UUID id) {
    return archiveAndDeleteChunk(List.of(id), ArchiveReason.EXHAUSTED) != 0;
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
  protected void lockArchiveCandidates(List<UUID> ids) {
    tags.lockTagWrites(ids);
  }

  @Override
  protected int archiveAndDeleteChunk(List<UUID> ids, ArchiveReason reason) {
    String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
    // Lock each live master while checking for an archive of that exact id. A concurrent
    // cancellation waits for the owner and then finds its live row gone.
    // The lock is in the derived table because MariaDB has no FOR UPDATE OF, and FOR UPDATE on
    // the join would also lock the archive for update.
    // language=MySQL
    String archiveSql =
        """
        INSERT INTO scheduler_recurring_job_archive (
          id, cron_expr, zone_id, payload, on_success_payload, on_failure_payload,
          business_key, execution_target, created_at, caller_principal, archived_at, archive_reason)
        SELECT r.id, r.cron_expr, r.zone_id, r.payload, r.on_success_payload, r.on_failure_payload,
               r.business_key, r.execution_target, r.created_at, r.caller_principal, NOW(3), ?
        FROM (
          SELECT id, cron_expr, zone_id, payload, on_success_payload, on_failure_payload,
                 business_key, execution_target, created_at, caller_principal
          FROM scheduler_recurring_job
          WHERE id IN (%s)
          FOR UPDATE
        ) r
        LEFT JOIN scheduler_recurring_job_archive a ON a.id = r.id
        WHERE a.id IS NULL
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
    reservations.deleteReservationsByOwners(ids, OWNER_TABLE_RECURRING);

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
}
