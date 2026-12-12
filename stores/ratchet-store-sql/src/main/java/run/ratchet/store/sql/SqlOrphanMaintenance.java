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

import static run.ratchet.store.entity.JobExecutionEntity.STALE_EXECUTION_ERROR_MESSAGE;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.RowValues;

/** Reads orphan completion metadata and closes abandoned execution records. */
public final class SqlOrphanMaintenance {

  private SqlOrphanMaintenance() {}

  public static Optional<JobEntity> findCompletionSnapshot(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      UUID jobId,
      Function<Object, UUID> decodeUuid) {
    String sql =
        """
        SELECT j.job_type, j.depends_on, q.claim_seq, q.picked_by, q.attempts, j.max_retries,
               j.priority, j.business_key, j.recurring_master_id, j.row_version
        FROM scheduler_job j JOIN scheduler_job_queue q ON q.job_id = j.job_id
        WHERE j.job_id = ?
        """;
    List<?> rows =
        NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(jobId)).getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    Object[] row = (Object[]) rows.get(0);
    JobEntity snapshot = new JobEntity();
    snapshot.setId(jobId);
    snapshot.setStatus(JobStatus.RUNNING);
    snapshot.setJobType(JobExecutionType.valueOf(row[0].toString()));
    snapshot.setDependsOn(decodeUuid.apply(row[1]));
    snapshot.setClaimSeq(((Number) row[2]).longValue());
    snapshot.restorePickedBy(row[3] == null ? null : row[3].toString());
    snapshot.setAttempts(((Number) row[4]).intValue());
    snapshot.setMaxRetries(((Number) row[5]).intValue());
    snapshot.setPriority(RowValues.safeJobPriority(((Number) row[6]).intValue()));
    snapshot.setBusinessKey(RowValues.stringOrNull(row[7]));
    snapshot.setRecurringMasterId(decodeUuid.apply(row[8]));
    snapshot.setRowVersion(((Number) row[9]).intValue());
    return Optional.of(snapshot);
  }

  // The dialect supplies the update and its time conversion. Runtime values are bound below.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public static int closeStaleExecutions(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      String sql,
      Function<Instant, Timestamp> toCutoffTimestamp,
      Instant cutoff,
      int limit) {
    if (limit <= 0) {
      return 0;
    }
    try {
      ctx.flushBeforeNativeClear();
      int canceled =
          new SqlExecutionHistory(ctx, codec)
              .closeAbandonedCanceledExecutions(cutoff, Instant.now(), limit);
      int remaining = limit - canceled;
      if (remaining == 0) {
        ctx.em().clear();
        return canceled;
      }
      Timestamp cutoffTimestamp = toCutoffTimestamp.apply(cutoff);
      Query query = NativeQueries.create(ctx.em(), sql);
      query.setParameter(1, STALE_EXECUTION_ERROR_MESSAGE);
      // SQL Server puts TOP (?) ahead of its three cutoff predicates.
      int parameter = 2;
      if (codec == SqlDialectCodec.SQLSERVER) {
        query.setParameter(parameter++, remaining);
      }
      query.setParameter(parameter++, cutoffTimestamp);
      query.setParameter(parameter++, cutoffTimestamp);
      query.setParameter(parameter++, cutoffTimestamp);
      if (codec != SqlDialectCodec.SQLSERVER) {
        query.setParameter(parameter, remaining);
      }
      int closed = query.executeUpdate();
      ctx.em().clear();
      return canceled + closed;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("close stale executions", e);
    }
  }
}
