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

import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_RECURRING;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlRecurringJobOperations;

/**
 * Oracle implementation of {@link RecurringJobStore} against the dedicated {@code
 * scheduler_recurring_job} table.
 */
final class OracleRecurringJobOperations extends SqlRecurringJobOperations {

  // language=Oracle
  private static final String SELECT_COLUMNS =
      """
      id, priority, max_retries, backoff_policy, backoff_param_ms, timeout_sec, cron_expr,
      zone_id, next_fire, is_paused, paused_at, payload, on_success_payload,
      on_failure_payload, business_key, resource_name, execution_target, created_at,
      caller_principal, encrypted_payload, misfire_policy, max_catch_up_executions,
      overlap_policy
      """;

  // language=Oracle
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

  // language=Oracle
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

  private final OracleStoreContext ctx;
  private final OracleBusinessKeyReservations reservations;

  OracleRecurringJobOperations(
      OracleStoreContext ctx,
      OracleBusinessKeyReservations reservations,
      TagStore tags,
      Consumer<List<JobEntity>> insertChildren) {
    super(
        ctx,
        SqlDialectCodec.ORACLE,
        SELECT_COLUMNS,
        INSERT_DEFINITION,
        UPDATE_DEFINITION,
        (key, id) ->
            reservations.insertReservation(
                key, id, OracleBusinessKeyReservations.OWNER_TABLE_RECURRING),
        tags,
        insertChildren);
    this.ctx = ctx;
    this.reservations = reservations;
  }

  @Override
  protected DuePage lockDue(int limit, DueFilter filter, RecurringScanPosition after) {
    // Oracle cannot combine FETCH FIRST with FOR UPDATE SKIP LOCKED. Read the definition
    // under the lock so an update between statements cannot fire the old definition.
    return discoverAndLock(
        limit,
        filter,
        after,
        "r.is_paused = FALSE AND r.next_fire <= CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)",
        "FETCH FIRST ? ROWS ONLY",
        "");
  }

  @Override
  protected Timestamp orphanCutoff(Instant nodeStartTime) {
    return OracleTimestamps.microTimestamp(nodeStartTime);
  }

  @Override
  protected int archiveAndDeleteChunk(List<UUID> ids, ArchiveReason reason) {
    String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
    // 1. Insert archive rows from live rows. IGNORE_ROW_ON_DUPKEY_INDEX gives INSERT IGNORE
    // semantics so concurrent cancels of the same id silently skip the duplicate archive row
    // (the loser's row violates the archive PK); the DELETE below is naturally idempotent. The
    // statement's row count is unused, so this hint's count behavior does not matter here.
    // language=Oracle
    String archiveSql =
        "INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_recurring_job_archive(id)) */"
            + " INTO scheduler_recurring_job_archive ("
            + "id, cron_expr, zone_id, payload, on_success_payload, on_failure_payload,"
            + " business_key, execution_target, created_at, caller_principal, archived_at,"
            + " archive_reason)"
            + " SELECT id, cron_expr, zone_id, payload, on_success_payload,"
            + " on_failure_payload, business_key, execution_target, created_at,"
            + " caller_principal, CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP), ?"
            + " FROM scheduler_recurring_job WHERE id IN ("
            + placeholders
            + ")";
    Query archiveQ = NativeQueries.create(ctx.em(), archiveSql);
    int p = 1;
    archiveQ.setParameter(p++, reason.name());
    for (UUID id : ids) {
      archiveQ.setParameter(p++, UuidRawConverter.toBytes(id));
    }
    archiveQ.executeUpdate();

    // 2. Delete bkres rows owned by these recurring masters.
    reservations.deleteReservationsByOwners(ids, OWNER_TABLE_RECURRING);

    // 3. Delete recurring-master tag rows. scheduler_job_tag.job_id is polymorphic since
    // fk_job_tag_job was dropped; the SQL FK no longer cascades, so cancel must explicitly drop
    // the rows or they'd outlive the master row.
    // language=Oracle
    String tagDeleteSql = "DELETE FROM scheduler_job_tag WHERE job_id IN (" + placeholders + ")";
    Query tagDeleteQ = NativeQueries.create(ctx.em(), tagDeleteSql);
    int tp = 1;
    for (UUID id : ids) {
      tagDeleteQ.setParameter(tp++, UuidRawConverter.toBytes(id));
    }
    tagDeleteQ.executeUpdate();

    // 4. Delete live rows.
    // language=Oracle
    String deleteSql = "DELETE FROM scheduler_recurring_job WHERE id IN (" + placeholders + ")";
    Query deleteQ = NativeQueries.create(ctx.em(), deleteSql);
    p = 1;
    for (UUID id : ids) {
      deleteQ.setParameter(p++, UuidRawConverter.toBytes(id));
    }
    return deleteQ.executeUpdate();
  }
}
