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

import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.HELD_BY_NODE;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.BusinessKeyReservations;

/**
 * Reservation ownership and hold reconciliation inside the calling store transaction.
 *
 * <p>Cancel and release lock the job before its reservation. Delete and archive lock jobs in
 * ascending id order before checking holds by owner. Sweeps lock each page's jobs in id order, then
 * lock holds by business key. They skip busy jobs and holds. A hold with no job row is fenced by
 * its owner and claim. Submit reserves a key for a fresh id.
 */
public abstract class SqlBusinessKeyReservations {
  protected static final int OWNER_PAGE_SIZE = 500;
  private static final int EXPIRED_HOLD_PAGES = 10;
  protected final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final Function<Object, UUID> decodeOwner;
  private final ExpiryPaging paging;

  protected SqlBusinessKeyReservations(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      Function<Object, UUID> decodeOwner,
      ExpiryPaging paging) {
    this.ctx = ctx;
    this.codec = codec;
    this.decodeOwner = decodeOwner;
    this.paging = paging;
  }

  /** Each database has its own duplicate-key and transaction semantics. */
  public abstract boolean tryReserve(String businessKey, UUID ownerJobId, String ownerTable);

  protected enum ExpiryPaging {
    LIMIT_OFFSET("LIMIT ? OFFSET ?"),
    OFFSET_FETCH("OFFSET ? ROWS FETCH NEXT ? ROWS ONLY");
    private final String clause;

    ExpiryPaging(String clause) {
      this.clause = clause;
    }

    private void bind(Query query, int size, int skipped) {
      if (this == LIMIT_OFFSET) {
        query.setParameter(2, size).setParameter(3, skipped);
      } else {
        query.setParameter(2, skipped).setParameter(3, size);
      }
    }
  }

  protected String heldOwnersSql(String placeholders) {
    return """
    SELECT owner_job_id FROM scheduler_business_key_reservation
    WHERE owner_job_id IN (%s) AND owner_table = 'QUEUE' AND held_until IS NOT NULL
    """
        .formatted(placeholders);
  }

  protected String lockHoldsSql(String placeholders, String predicate) {
    return """
    SELECT business_key, owner_job_id, held_claim_seq FROM scheduler_business_key_reservation
    WHERE business_key IN (%s) AND %s
    FOR UPDATE SKIP LOCKED
    """
        .formatted(placeholders, predicate);
  }

  protected String deleteSingleHoldSql() {
    return """
    DELETE FROM scheduler_business_key_reservation
    WHERE business_key = ? AND owner_job_id = ? AND owner_table = 'QUEUE' AND held_claim_seq = ?
      AND held_until IS NOT NULL
    """;
  }

  protected String deleteLockedSql(String placeholders) {
    return """
    DELETE FROM scheduler_business_key_reservation
    WHERE business_key IN (%s) AND owner_table = 'QUEUE' AND held_until IS NOT NULL
    """
        .formatted(placeholders);
  }

  private String jobLockSql(String column, String placeholders, boolean skipLocked) {
    if (codec == SqlDialectCodec.SQLSERVER) {
      return """
      SELECT %s FROM scheduler_job WITH (UPDLOCK, ROWLOCK, FORCESEEK, INDEX(pk_scheduler_job)%s)
      WHERE job_id IN (%s) ORDER BY job_id
      """
          .formatted(column, skipLocked ? ", READPAST" : "", placeholders);
    }
    return """
    SELECT %s FROM scheduler_job%s WHERE job_id IN (%s) ORDER BY job_id FOR UPDATE%s
    """
        .formatted(
            column,
            codec == SqlDialectCodec.MYSQL ? " FORCE INDEX (PRIMARY)" : "",
            placeholders,
            skipLocked ? " SKIP LOCKED" : "");
  }

  private List<UUID> readJobs(String sql, List<UUID> ids) {
    Query query = NativeQueries.create(ctx.em(), sql);
    int index = 1;
    for (UUID id : ids) query.setParameter(index++, codec.uuid(id));
    List<UUID> jobs = new ArrayList<>();
    for (Object row : query.getResultList()) jobs.add(decodeOwner.apply(row));
    return jobs;
  }

  private List<UUID> existingJobs(List<UUID> ids) {
    return readJobs(
        "SELECT job_id FROM scheduler_job WHERE job_id IN (" + placeholders(ids.size()) + ")", ids);
  }

  private static String placeholders(int size) {
    return String.join(",", Collections.nCopies(size, "?"));
  }

  /**
   * Locking reads that {@link #releaseBusinessKeyHold} tries in order on the hold it found, bound
   * like {@link #deleteSingleHoldSql}. The first read that returns the row lets the delete go
   * ahead. If none returns it, the release deletes nothing. With no reads, the delete runs at once.
   */
  protected List<String> releaseLockSql(boolean jobLocked) {
    return List.of();
  }

  protected record HoldExpiry(Instant instant, String comparison) {
    public static HoldExpiry strictlyBefore(Instant instant) {
      return new HoldExpiry(instant, "held_until < ?");
    }

    private String eligible() {
      return "owner_table = 'QUEUE' AND held_until IS NOT NULL AND " + comparison;
    }
  }

  protected HoldExpiry holdExpiry(Instant now) {
    var cutoff = new ExclusiveMicrosecondCutoff(now);
    return new HoldExpiry(cutoff.floor(), "held_until " + cutoff.operator() + " ?");
  }

  protected String expiryLockPredicate(HoldExpiry expiry) {
    return expiry.eligible();
  }

  public int deleteReservationByOwner(UUID ownerJobId, String ownerTable) {
    String sql =
        "DELETE FROM scheduler_business_key_reservation WHERE owner_job_id = ? AND owner_table = ?";
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, codec.uuid(ownerJobId))
        .setParameter(2, ownerTable)
        .executeUpdate();
  }

  public final List<UUID> heldOwners(List<UUID> ids) {
    List<UUID> held = new ArrayList<>();
    for (int start = 0; start < ids.size(); start += OWNER_PAGE_SIZE) {
      List<UUID> chunk = ids.subList(start, Math.min(start + OWNER_PAGE_SIZE, ids.size()));
      String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
      Query query = NativeQueries.create(ctx.em(), heldOwnersSql(placeholders));
      int parameter = 1;
      for (UUID id : chunk) {
        query.setParameter(parameter++, codec.uuid(id));
      }
      for (Object row : query.getResultList()) {
        held.add(decodeOwner.apply(row));
      }
    }
    return held;
  }

  public final void deleteReservationsByOwners(List<UUID> ownerJobIds, String ownerTable) {
    if (ownerJobIds.isEmpty()) {
      return;
    }
    for (int start = 0; start < ownerJobIds.size(); start += OWNER_PAGE_SIZE) {
      deleteReservationsByOwnersChunk(
          ownerJobIds.subList(start, Math.min(start + OWNER_PAGE_SIZE, ownerJobIds.size())),
          ownerTable);
    }
  }

  protected void deleteReservationsByOwnersChunk(List<UUID> ownerJobIds, String ownerTable) {
    String placeholders = String.join(",", Collections.nCopies(ownerJobIds.size(), "?"));
    String sql = deleteOwnersSql(placeholders);
    Query query = NativeQueries.create(ctx.em(), sql);
    int parameter = 1;
    for (UUID ownerJobId : ownerJobIds) {
      query.setParameter(parameter++, codec.uuid(ownerJobId));
    }
    query.setParameter(parameter, ownerTable).executeUpdate();
  }

  protected String deleteOwnersSql(String placeholders) {
    return "DELETE FROM scheduler_business_key_reservation WHERE owner_job_id IN ("
        + placeholders
        + ") AND owner_table = ?";
  }

  protected String holdReservationSql() {
    return """
    UPDATE scheduler_business_key_reservation
    SET held_until = ?, held_by_node = ?, held_claim_seq = ?
    WHERE business_key = (SELECT business_key FROM scheduler_job WHERE job_id = ?)
      AND owner_job_id = ? AND owner_table = 'QUEUE'
    """;
  }

  public final void holdReservation(UUID id, Instant until, String nodeId, long claimSeq) {
    NativeQueries.create(ctx.em(), holdReservationSql())
        .setParameter(1, Timestamp.from(until))
        .setParameter(2, nodeId)
        .setParameter(3, claimSeq)
        .setParameter(4, codec.uuid(id))
        .setParameter(5, codec.uuid(id))
        .executeUpdate();
  }

  public final boolean releaseBusinessKeyHold(UUID jobId, long claimSeq) {
    return ctx.timedStoreOperation(
        "release_business_key_hold",
        () -> {
          try {
            // Lock before any snapshot read so a concurrent cancel can commit its hold.
            List<?> keys =
                NativeQueries.create(ctx.em(), jobLockSql("business_key", "?", false))
                    .setParameter(1, codec.uuid(jobId))
                    .getResultList();
            boolean jobLocked = !keys.isEmpty();
            if (!jobLocked) {
              // An orphan has no job key. Discover it without locking the owner index.
              keys =
                  NativeQueries.create(
                          ctx.em(),
                          """
                          SELECT business_key FROM scheduler_business_key_reservation
                          WHERE owner_job_id = ? AND owner_table = 'QUEUE'
                            AND held_claim_seq = ? AND held_until IS NOT NULL
                          """)
                      .setParameter(1, codec.uuid(jobId))
                      .setParameter(2, claimSeq)
                      .getResultList();
            }
            if (keys.isEmpty() || keys.get(0) == null) return false;
            Object key = keys.get(0);
            if (!lockHoldForRelease(key, jobId, claimSeq, jobLocked)) return false;
            String deleteSql = deleteSingleHoldSql();
            return NativeQueries.create(ctx.em(), deleteSql)
                    .setParameter(1, key)
                    .setParameter(2, codec.uuid(jobId))
                    .setParameter(3, claimSeq)
                    .executeUpdate()
                > 0;
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("release business key hold", e);
          }
        },
        released -> released ? "deleted" : "miss");
  }

  private boolean lockHoldForRelease(
      Object businessKey, UUID jobId, long claimSeq, boolean jobLocked) {
    List<String> reads = releaseLockSql(jobLocked);
    if (reads.isEmpty()) {
      return true;
    }
    for (String sql : reads) {
      List<?> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, businessKey)
              .setParameter(2, codec.uuid(jobId))
              .setParameter(3, claimSeq)
              .getResultList();
      if (!rows.isEmpty()) {
        return true;
      }
    }
    return false;
  }

  public final int releaseBusinessKeyHolds(List<String> nodeIds) {
    if (nodeIds.isEmpty()) {
      return 0;
    }
    return ctx.timedStoreOperation(
        "release_business_key_holds",
        () -> {
          try {
            int deleted = 0;
            for (int start = 0; start < nodeIds.size(); start += OWNER_PAGE_SIZE) {
              List<String> chunk =
                  nodeIds.subList(start, Math.min(start + OWNER_PAGE_SIZE, nodeIds.size()));
              var owners = codec.exactTextKeys(HELD_BY_NODE, chunk);
              String predicate =
                  "owner_table = 'QUEUE' AND held_until IS NOT NULL AND " + owners.sql();
              Query select =
                  NativeQueries.create(
                      ctx.em(),
                      """
                      SELECT business_key, owner_job_id, held_claim_seq
                      FROM scheduler_business_key_reservation
                      WHERE %s
                      """
                          .formatted(predicate));
              owners.bind(select, 1);
              List<?> keys = select.getResultList();
              deleted += sweep(keys, predicate, owners.parameters());
            }
            return deleted;
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("release business key holds", e);
          }
        },
        count -> count > 0 ? "deleted" : "miss");
  }

  public final int deleteExpiredBusinessKeyHolds(Instant now, int limit) {
    if (limit <= 0) {
      return 0;
    }
    return ctx.timedStoreOperation(
        "delete_expired_business_key_holds",
        () -> {
          try {
            HoldExpiry expiry = holdExpiry(now);
            Timestamp timestamp = Timestamp.from(expiry.instant());
            String selectSql =
                """
                SELECT business_key, owner_job_id, held_claim_seq
                FROM scheduler_business_key_reservation
                WHERE %s
                ORDER BY held_until, business_key %s
                """
                    .formatted(expiry.eligible(), paging.clause);
            int deleted = 0;
            int skipped = 0;
            // Read the candidates in expiry order, one page at a time. A hold this call did not
            // delete (locked by another transaction, or changed since the read) stays in front of
            // the next page, so the offset steps over it.
            for (int page = 0; page < EXPIRED_HOLD_PAGES && deleted < limit; page++) {
              int size = limit - deleted;
              Query select = NativeQueries.create(ctx.em(), selectSql).setParameter(1, timestamp);
              paging.bind(select, size, skipped);
              List<?> keys = select.getResultList();
              List<Timestamp> params = List.of(timestamp);
              int pageDeleted = sweep(keys, expiryLockPredicate(expiry), params);
              deleted += pageDeleted;
              skipped += keys.size() - pageDeleted;
              if (keys.size() < size) {
                break;
              }
            }
            return deleted;
          } catch (RuntimeException e) {
            throw ctx.translateTransientStoreException("delete expired business key holds", e);
          }
        },
        count -> count > 0 ? "deleted" : "miss");
  }

  private Set<UUID> busyJobs(Map<String, Hold> candidates) {
    var ids =
        candidates.values().stream()
            .map(Hold::ownerJobId)
            .distinct()
            .sorted(Comparator.comparing(UUID::toString))
            .toList();
    Set<UUID> busy = new HashSet<>();
    for (int start = 0; start < ids.size(); start += OWNER_PAGE_SIZE) {
      var chunk = ids.subList(start, Math.min(start + OWNER_PAGE_SIZE, ids.size()));
      // A plain read distinguishes a missing job from a skipped lock. An orphan has no job
      // to wait for. It competes only for the same primary key, which the sweep skips if busy.
      var present = existingJobs(chunk);
      if (present.isEmpty()) continue;
      busy.addAll(present);
      busy.removeAll(readJobs(jobLockSql("job_id", placeholders(present.size()), true), present));
    }
    return busy;
  }

  private int sweep(List<?> keys, String predicate, List<?> predicateParams) {
    Map<String, Hold> candidates = new HashMap<>();
    for (Object value : keys) {
      Object[] row = (Object[]) value;
      candidates.put(
          (String) row[0], new Hold(decodeOwner.apply(row[1]), ((Number) row[2]).longValue()));
    }
    Set<UUID> busy = busyJobs(candidates);
    candidates.values().removeIf(hold -> busy.contains(hold.ownerJobId()));
    var ordered = BusinessKeyReservations.holdDeleteOrder(new ArrayList<>(candidates.keySet()));
    int deleted = 0;
    for (int start = 0; start < ordered.size(); start += OWNER_PAGE_SIZE) {
      var chunk = ordered.subList(start, Math.min(start + OWNER_PAGE_SIZE, ordered.size()));
      String placeholders = placeholders(chunk.size());
      List<String> locked = new ArrayList<>();
      String sql = lockHoldsSql(placeholders, predicate);
      Query query = NativeQueries.create(ctx.em(), sql);
      int parameter = 1;
      for (String key : chunk) {
        query.setParameter(parameter++, key);
      }
      for (Object value : predicateParams) {
        query.setParameter(parameter++, value);
      }
      for (Object value : query.getResultList()) {
        Object[] row = (Object[]) value;
        String key = (String) row[0];
        Hold hold = new Hold(decodeOwner.apply(row[1]), ((Number) row[2]).longValue());
        if (hold.equals(candidates.get(key))) {
          locked.add(key);
        }
      }
      // The locking read checked the exact node or expiry, owner and claim. Those rows
      // cannot change before this transaction deletes them.
      if (!locked.isEmpty()) {
        Query delete = NativeQueries.create(ctx.em(), deleteLockedSql(placeholders(locked.size())));
        int index = 1;
        for (String key : locked) delete.setParameter(index++, key);
        deleted += delete.executeUpdate();
      }
    }
    return deleted;
  }

  private record Hold(UUID ownerJobId, long claimSeq) {}
}
