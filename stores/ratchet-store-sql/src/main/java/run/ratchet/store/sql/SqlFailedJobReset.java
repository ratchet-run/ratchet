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
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.RowValues;

/**
 * Rebuilds hot queue rows and their reservations while holding the retry selection and batch locks.
 */
public final class SqlFailedJobReset {
  public interface BatchAndReservations {
    boolean lockOpenRetryBatch(UUID batchId);

    void pauseRetriedChildren(UUID batchId, List<UUID> ids);

    void decrementRetryFailures(UUID batchId, int count, long durationMs);

    void reserveRetry(String businessKey, UUID id);
  }

  public record Statements(
      String lockFailedJob, String insertJob, String insertSelection, String reserveSelection) {}

  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final Statements statements;
  private final BatchAndReservations batches;

  public SqlFailedJobReset(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      Statements statements,
      BatchAndReservations batches) {
    this.ctx = ctx;
    this.codec = codec;
    this.statements = statements;
    this.batches = batches;
  }

  private static final String CLEAR_JOB =
      """
        UPDATE scheduler_job
        SET row_version = row_version + 1, terminal_status = NULL, canceled_claim_seq = NULL, completion_token = NULL, terminal_error = NULL,
            job_result = NULL, result_type = NULL,
            execution_start_time = NULL, execution_end_time = NULL,
            execution_duration_ms = NULL, queue_wait_ms = NULL,
            total_attempts = NULL, terminated_at = NULL
        WHERE job_id = ? AND terminal_status = 'FAILED'
        """;

  private static final String CLEAR_SELECTION =
      """
          UPDATE scheduler_job
          SET row_version = row_version + 1, terminal_status = NULL, canceled_claim_seq = NULL, completion_token = NULL, terminal_error = NULL,
              job_result = NULL, result_type = NULL,
              execution_start_time = NULL, execution_end_time = NULL,
              execution_duration_ms = NULL, queue_wait_ms = NULL,
              total_attempts = NULL, terminated_at = NULL
          WHERE terminal_status = 'FAILED' AND job_id IN (%s)
          """;

  private static long duration(Object value) {
    return JobCompletionPlan.batchContributionMs((Number) value);
  }

  private record Failures(int count, long durationMs) {
    Failures plus(Failures other) {
      return new Failures(count + other.count, durationMs + other.durationMs);
    }
  }

  public boolean reset(UUID id) {

    @SuppressWarnings("unchecked")
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), statements.lockFailedJob())
            .setParameter(1, codec.uuid(id))
            .getResultList();
    if (rows.isEmpty()) {
      return false;
    }
    Object[] row = rows.get(0);
    String terminal = (String) row[0];
    if (!"FAILED".equals(terminal)) {
      return false;
    }
    String jobType = (String) row[1];
    if ("BATCH_PARENT".equals(jobType)) {
      return false;
    }
    UUID batchId = "BATCH_CHILD".equals(jobType) ? RowValues.uuidOrNull(row[8]) : null;
    if ("BATCH_CHILD".equals(jobType)
        && (batchId == null || !batches.lockOpenRetryBatch(batchId))) {
      return false;
    }
    int priority = ((Number) row[2]).intValue();
    String businessKey = (String) row[3];
    int timeoutSec = ((Number) row[4]).intValue();
    int maxRetries = ((Number) row[5]).intValue();
    String executionTarget = (String) row[6];
    long claimSeq = ((Number) row[7]).longValue();

    NativeQueries.create(ctx.em(), CLEAR_JOB).setParameter(1, codec.uuid(id)).executeUpdate();

    NativeQueries.create(ctx.em(), statements.insertJob())
        .setParameter(1, codec.uuid(id))
        .setParameter(2, jobType)
        .setParameter(3, priority)
        .setParameter(4, businessKey)
        .setParameter(5, timeoutSec)
        .setParameter(6, maxRetries)
        .setParameter(7, executionTarget)
        .setParameter(8, claimSeq)
        .executeUpdate();

    if (businessKey != null) {
      try {
        batches.reserveRetry(businessKey, id);
      } catch (RuntimeException e) {
        // MariaDB reports only PRIMARY. The business key is the reservation's only unique key.
        if (ctx.constraintDetector().isDuplicateKey(e)) {
          throw new RatchetTransientStoreException(
              "Cannot resurrect job " + id + ": business key already held", e);
        }
        throw e;
      }
    }
    if (batchId != null) {
      batches.pauseRetriedChildren(batchId, List.of(id));
      batches.decrementRetryFailures(batchId, 1, duration(row[9]));
    }
    return true;
  }

  public int reset(List<UUID> ids) {
    if (ids.isEmpty()) {
      return 0;
    }
    try {
      String placeholders = "?,".repeat(ids.size() - 1) + "?";

      // Lock every selected child, whatever its status: a running child left unlocked could fail
      // again before the clear, which would requeue it with its failure still on the batch.
      String sql =
          codec.lockSqlWhere(
              "scheduler_job",
              "job_type = 'BATCH_CHILD' AND job_id IN (" + placeholders + ")",
              "depends_on, execution_duration_ms, terminal_status");
      @SuppressWarnings("unchecked")
      List<Object[]> children = bindIds(sql, ids).getResultList();
      var failures = new TreeMap<UUID, Failures>();
      for (Object[] child : children) {
        if (!"FAILED".equals(child[2])) continue; // The cleared count rejects the selection.
        UUID batchId = RowValues.uuidOrNull(child[0]);
        if (batchId == null)
          throw new RatchetTransientStoreException("Missing batch during bulk retry");
        failures.merge(batchId, new Failures(1, duration(child[1])), Failures::plus);
      }
      int cleared = bindIds(CLEAR_SELECTION.formatted(placeholders), ids).executeUpdate();
      requireCompleteBulkSelection(ids, cleared);

      // Lock each parent and batch before inserting hot rows: a batch cascade holding the
      // parent scans hot rows and must not wait on rows this reset has not committed.

      for (UUID batchId : failures.keySet()) {
        if (!batches.lockOpenRetryBatch(batchId)) {
          throw new RatchetTransientStoreException(
              "Bulk retry selection changed concurrently: batch finished or missing");
        }
      }

      int inserted =
          bindIds(statements.insertSelection().formatted(placeholders), ids).executeUpdate();
      if (inserted != ids.size()) {
        throw new IllegalStateException(
            "Bulk retry inserted " + inserted + " queue rows for " + ids.size() + " jobs");
      }

      try {
        bindIds(statements.reserveSelection().formatted(placeholders), ids).executeUpdate();
      } catch (RuntimeException e) {
        if (ctx.constraintDetector().isDuplicateKey(e)) {
          throw new RatchetTransientStoreException(
              "Cannot bulk-resurrect jobs: business key already held", e);
        }
        throw e;
      }
      failures.forEach(
          (batchId, failed) -> {
            batches.pauseRetriedChildren(batchId, ids);
            batches.decrementRetryFailures(batchId, failed.count(), failed.durationMs());
          });
      return ids.size();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("bulk reset failed jobs to pending", e);
    }
  }

  private static void requireCompleteBulkSelection(List<UUID> ids, int cleared) {
    if (cleared != ids.size()) {
      throw new RatchetTransientStoreException(
          "Bulk retry selection changed concurrently: selected "
              + ids.size()
              + " jobs but reset "
              + cleared);
    }
  }

  private Query bindIds(String sql, List<UUID> ids) {
    Query query = NativeQueries.create(ctx.em(), sql);
    for (int i = 0; i < ids.size(); i++) {
      query.setParameter(i + 1, codec.uuid(ids.get(i)));
    }
    return query;
  }
}
