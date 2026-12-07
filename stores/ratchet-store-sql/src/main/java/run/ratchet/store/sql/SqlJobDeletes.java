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
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.internal.NativeQueries;

/** Deletes jobs within the caller's transaction and retains held reservation owners. */
public final class SqlJobDeletes {
  private static final int CHUNK_SIZE = SqlBusinessKeyReservations.OWNER_PAGE_SIZE;
  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final SqlBusinessKeyReservations reservations;

  public SqlJobDeletes(
      AbstractSqlStoreContext ctx, SqlDialectCodec codec, SqlBusinessKeyReservations reservations) {
    this.ctx = ctx;
    this.codec = codec;
    this.reservations = reservations;
  }

  public void delete(UUID id) {
    List<UUID> ids = List.of(id);
    lockDeleteRows(ids);
    if (!reservations.heldOwners(ids).isEmpty()) {
      throw new IllegalStateException(
          "Job " + id + " cannot be deleted while its business key is held");
    }
    reservations.deleteReservationByOwner(id);
    NativeQueries.create(ctx.em(), "DELETE FROM scheduler_job WHERE job_id = ?")
        .setParameter(1, codec.uuid(id))
        .executeUpdate();
  }

  public int deleteJobsByIds(List<UUID> ids) {
    lockDeleteRows(ids);
    List<UUID> held = reservations.heldOwners(ids);
    List<UUID> deletable = ids.stream().filter(id -> !held.contains(id)).toList();
    if (deletable.isEmpty()) return 0;
    reservations.deleteReservationsByOwners(deletable);
    int deleted = 0;
    for (int start = 0; start < deletable.size(); start += CHUNK_SIZE) {
      List<UUID> chunk = deletable.subList(start, Math.min(start + CHUNK_SIZE, deletable.size()));
      deleted += bind(deleteSql(chunk.size()), chunk).executeUpdate();
    }
    return deleted;
  }

  public int deleteTerminalJobsByIds(List<UUID> ids) {
    reservations.deleteReservationsByOwners(ids);
    return bind(deleteSql(ids.size()) + " AND terminal_status IS NOT NULL", ids).executeUpdate();
  }

  private void lockDeleteRows(List<UUID> ids) {
    List<UUID> ordered =
        ids.stream().distinct().sorted(Comparator.comparing(UUID::toString)).toList();
    // Queue rows precede job rows, which precede reservation reads and writes.
    for (String table : List.of("scheduler_job_queue", "scheduler_job")) {
      for (int start = 0; start < ordered.size(); start += CHUNK_SIZE) {
        List<UUID> chunk = ordered.subList(start, Math.min(start + CHUNK_SIZE, ordered.size()));
        bind(lockSql(table, placeholders(chunk.size())), chunk).getResultList();
      }
    }
  }

  private String lockSql(String table, String placeholders) {
    String source =
        switch (codec) {
          case MYSQL -> table + " FORCE INDEX (PRIMARY)";
          case SQLSERVER -> table + " WITH (UPDLOCK, ROWLOCK)";
          case ORACLE, POSTGRESQL -> table;
        };
    return "SELECT job_id FROM "
        + source
        + " WHERE job_id IN ("
        + placeholders
        + ") ORDER BY job_id"
        + (codec == SqlDialectCodec.SQLSERVER ? "" : " FOR UPDATE");
  }

  private static String deleteSql(int count) {
    return "DELETE FROM scheduler_job WHERE job_id IN (" + placeholders(count) + ")";
  }

  private static String placeholders(int count) {
    return String.join(",", Collections.nCopies(count, "?"));
  }

  private Query bind(String sql, List<UUID> ids) {
    Query query = NativeQueries.create(ctx.em(), sql);
    int parameter = 1;
    for (UUID id : ids) {
      query.setParameter(parameter++, codec.uuid(id));
    }
    return query;
  }
}
