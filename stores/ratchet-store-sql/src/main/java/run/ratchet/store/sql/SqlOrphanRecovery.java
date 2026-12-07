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

import static run.ratchet.store.entity.JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ExhaustedOrphan;

/** Handles the confirmed rows and execution records of a SQL orphan sweep. */
public final class SqlOrphanRecovery {

  private SqlOrphanRecovery() {}

  public static List<UUID> candidateIds(List<?> rows, Function<Object, UUID> decodeUuid) {
    List<UUID> ids = new ArrayList<>(rows.size());
    for (Object row : rows) {
      ids.add(decodeUuid.apply(row));
    }
    return ids;
  }

  public record ConfirmedClaims(
      List<UUID> confirmed,
      List<UUID> resettable,
      List<UUID> exhaustedIds,
      List<ExhaustedOrphan> exhausted) {}

  /** Classifies locked rows from dialects that return owner liveness with claim metadata. */
  public static ConfirmedClaims classifyCurrentRows(
      List<?> lockedRows, int maxCrashRedeliveries, Function<Object, UUID> decodeUuid) {
    List<UUID> confirmed = new ArrayList<>();
    List<UUID> resettable = new ArrayList<>();
    List<UUID> exhaustedIds = new ArrayList<>();
    List<ExhaustedOrphan> exhausted = new ArrayList<>();
    for (Object result : lockedRows) {
      Object[] row = (Object[]) result;
      if (((Number) row[4]).intValue() != 0) continue;
      UUID id = decodeUuid.apply(row[0]);
      int crashCount = ((Number) row[2]).intValue();
      confirmed.add(id);
      if (crashCount < maxCrashRedeliveries) {
        resettable.add(id);
      } else {
        exhaustedIds.add(id);
        exhausted.add(exhaustedOrphan(row, id, crashCount));
      }
    }
    return new ConfirmedClaims(confirmed, resettable, exhaustedIds, exhausted);
  }

  public static void addExhausted(
      List<ExhaustedOrphan> exhausted, List<?> rows, Function<Object, UUID> decodeUuid) {
    for (Object result : rows) {
      Object[] row = (Object[]) result;
      exhausted.add(
          new ExhaustedOrphan(
              decodeUuid.apply(row[0]),
              ((Number) row[1]).longValue(),
              ((Number) row[2]).intValue(),
              row[3] == null ? null : row[3].toString()));
    }
  }

  private static ExhaustedOrphan exhaustedOrphan(Object[] row, UUID id, int crashCount) {
    return new ExhaustedOrphan(
        id, ((Number) row[1]).longValue(), crashCount, row[3] == null ? null : row[3].toString());
  }

  public static void sortExhausted(List<ExhaustedOrphan> exhausted, List<UUID> candidateIds) {
    exhausted.sort(Comparator.comparingInt(row -> candidateIds.indexOf(row.jobId())));
  }

  // Dialects supply the existing close statement and bind only IDs that they confirmed.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public static <T> void closeConfirmedExecutions(
      AbstractSqlStoreContext ctx, String sql, List<T> confirmed, Function<T, ?> encodeId) {
    var close = NativeQueries.create(ctx.em(), sql);
    close.setParameter(1, ORPHAN_RECOVERY_ERROR_MESSAGE);
    int parameter = 2;
    for (T id : confirmed) {
      close.setParameter(parameter++, encodeId.apply(id));
    }
    close.executeUpdate();
  }
}
