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

import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_QUEUE;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.RowValues;

/** Deletes jobs within the caller's transaction and retains held reservation owners. */
public final class SqlJobDeletes {
  private static final int CHUNK_SIZE = SqlBusinessKeyReservations.OWNER_PAGE_SIZE;
  private static final String DLQ_ELIGIBILITY =
      """
      WHERE terminal_status = 'FAILED'
        AND terminated_at < ?
        AND NOT EXISTS (SELECT 1 FROM scheduler_batch pb
          JOIN scheduler_partition_set ps ON ps.set_id = pb.partition_set_id
          WHERE pb.partition_set_id IS NOT NULL AND ps.sealed_generation < pb.generation
            AND (scheduler_job.job_id = pb.batch_id OR (scheduler_job.job_type = 'BATCH_CHILD' AND scheduler_job.depends_on = pb.batch_id)))
      """;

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
    List<UUID> ids = lockDeleteRows(List.of(id));
    if (ids.isEmpty()) return;
    if (!reservations.heldOwners(ids).isEmpty()) {
      throw new IllegalStateException(
          "Job " + id + " cannot be deleted while its business key is held");
    }
    reservations.deleteReservationByOwner(id, OWNER_TABLE_QUEUE);
    NativeQueries.create(ctx.em(), "DELETE FROM scheduler_job WHERE job_id = ?")
        .setParameter(1, codec.uuid(id))
        .executeUpdate();
  }

  public int deleteJobsByIds(List<UUID> ids) {
    ids = lockDeleteRows(ids);
    List<UUID> held = reservations.heldOwners(ids);
    List<UUID> deletable = ids.stream().filter(id -> !held.contains(id)).toList();
    if (deletable.isEmpty()) return 0;
    reservations.deleteReservationsByOwners(deletable, OWNER_TABLE_QUEUE);
    int deleted = 0;
    for (int start = 0; start < deletable.size(); start += CHUNK_SIZE) {
      List<UUID> chunk = deletable.subList(start, Math.min(start + CHUNK_SIZE, deletable.size()));
      deleted += bind(deleteSql(chunk.size()), chunk).executeUpdate();
    }
    return deleted;
  }

  public int deleteTerminalJobsByIds(List<UUID> ids) {
    reservations.deleteReservationsByOwners(ids, OWNER_TABLE_QUEUE);
    int deleted = 0;
    for (int start = 0; start < ids.size(); start += CHUNK_SIZE) {
      var chunk = ids.subList(start, Math.min(start + CHUNK_SIZE, ids.size()));
      deleted +=
          bind(deleteSql(chunk.size()) + " AND terminal_status IS NOT NULL", chunk).executeUpdate();
    }
    return deleted;
  }

  public int deleteDlqOlderThan(Timestamp cutoff) {
    // Lock eligible owners in the same order as log appends before cascading to their lines.
    List<?> rows =
        NativeQueries.create(ctx.em(), "SELECT job_id FROM scheduler_job " + DLQ_ELIGIBILITY)
            .setParameter(1, cutoff)
            .getResultList();
    List<UUID> ids =
        rows.stream()
            .map(RowValues::uuidOrNull)
            .sorted(Comparator.comparing(UUID::toString))
            .toList();

    // FAILED rows have no live queue entry. Match the cold-row lock used by resurrection.
    String source =
        switch (codec) {
          case MYSQL -> "scheduler_job FORCE INDEX (PRIMARY) ";
          case SQLSERVER -> "scheduler_job WITH (UPDLOCK, ROWLOCK) ";
          default -> "scheduler_job ";
        };
    List<UUID> eligible = new ArrayList<>();
    for (int start = 0; start < ids.size(); start += CHUNK_SIZE) {
      List<UUID> chunk = ids.subList(start, Math.min(start + CHUNK_SIZE, ids.size()));
      String sql =
          "SELECT job_id FROM "
              + source
              + dlqIds(chunk.size())
              + " ORDER BY job_id"
              + (codec == SqlDialectCodec.SQLSERVER ? "" : " FOR UPDATE");
      for (Object row : bindDlqIds(sql, cutoff, chunk).getResultList()) {
        eligible.add(RowValues.uuidOrNull(row));
      }
    }

    int deleted = 0;
    for (int start = 0; start < eligible.size(); start += CHUNK_SIZE) {
      List<UUID> chunk = eligible.subList(start, Math.min(start + CHUNK_SIZE, eligible.size()));
      if (codec == SqlDialectCodec.MYSQL || codec == SqlDialectCodec.ORACLE) {
        reservations.deleteReservationsByOwners(chunk, OWNER_TABLE_QUEUE);
      }
      int chunkDeleted =
          bindDlqIds("DELETE FROM scheduler_job " + dlqIds(chunk.size()), cutoff, chunk)
              .executeUpdate();
      if (chunkDeleted != chunk.size()) {
        throw new RatchetTransientStoreException("DLQ purge eligibility changed during deletion");
      }
      deleted += chunkDeleted;
    }
    return deleted;
  }

  private static String dlqIds(int count) {
    return DLQ_ELIGIBILITY + " AND job_id IN (" + placeholders(count) + ")";
  }

  private Query bindDlqIds(String sql, Timestamp cutoff, List<UUID> ids) {
    Query query = NativeQueries.create(ctx.em(), sql).setParameter(1, cutoff);
    bindIds(query, ids, 2);
    return query;
  }

  private List<UUID> lockDeleteRows(List<UUID> ids) {
    List<UUID> locked = new ArrayList<>();
    List<UUID> ordered =
        ids.stream().distinct().sorted(Comparator.comparing(UUID::toString)).toList();
    // Queue rows precede job rows, which precede reservation reads and writes.
    for (String table : List.of("scheduler_job_queue", "scheduler_job")) {
      for (int start = 0; start < ordered.size(); start += CHUNK_SIZE) {
        List<UUID> chunk = ordered.subList(start, Math.min(start + CHUNK_SIZE, ordered.size()));
        List<?> rows = bind(lockSql(table, placeholders(chunk.size())), chunk).getResultList();
        if (table.equals("scheduler_job")) {
          for (Object row : rows) locked.add(RowValues.uuidOrNull(row));
        }
      }
    }
    return locked;
  }

  private String lockSql(String table, String placeholders) {
    String source =
        switch (codec) {
          case MYSQL -> table + " FORCE INDEX (PRIMARY)";
          case SQLSERVER -> table + " WITH (UPDLOCK, ROWLOCK, FORCESEEK(pk_" + table + "(job_id)))";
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
    bindIds(query, ids, 1);
    return query;
  }

  private void bindIds(Query query, List<UUID> ids, int parameter) {
    for (UUID id : ids) {
      query.setParameter(parameter++, codec.uuid(id));
    }
  }
}
