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

import static run.ratchet.store.sql.AbstractJobRowMapper.IDX_BACKOFF_POLICY;
import static run.ratchet.store.sql.AbstractJobRowMapper.IDX_JOB_ID;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.ArchiveHelper;
import run.ratchet.store.util.RowValues;

/**
 * Locks finished jobs for archiving and reads what the archive keeps. Columns that the archive does
 * not keep are read as {@code NULL}, so a value that cannot be decrypted never blocks the move. The
 * column order is the one {@link AbstractJobRowMapper} expects. A backoff policy this version does
 * not know is archived as {@code NONE}.
 */
public final class SqlTerminalJobRows {
  private SqlTerminalJobRows() {}

  /** Matches finished jobs whose type and status this node can read. */
  public static final String ARCHIVE_CANDIDATE =
      "c.terminal_status IN (%s) AND c.job_type IN (%s)"
          .formatted(
              names(Arrays.stream(JobStatus.values()).filter(JobStatus::isTerminal)),
              names(Arrays.stream(JobExecutionType.values())));

  private static String names(Stream<? extends Enum<?>> values) {
    return values.map(value -> "'" + value.name() + "'").collect(Collectors.joining(", "));
  }

  private static final String SELECT =
      """
      SELECT c.job_id, c.job_type, c.priority, c.max_retries, c.backoff_policy, c.backoff_param_ms,
           c.timeout_sec, c.cron_expr, c.zone_id, NULL AS payload, NULL AS params,
           c.target_class, c.method_name, c.idempotency_key, c.business_key, c.resource_name,
           NULL AS on_success_payload, NULL AS on_failure_payload, c.depends_on, c.superseded_by,
           c.created_at, c.caller_principal, c.terminal_status, c.terminal_error,
           c.total_attempts, c.terminated_at, c.execution_start_time, c.execution_end_time,
           c.execution_duration_ms, c.queue_wait_ms, %s, c.result_type,
           NULL AS trace_context, c.recurring_master_id,
           NULL AS status, NULL AS scheduled_time, NULL AS attempts, NULL AS picked_by, NULL AS picked_at,
           NULL AS paused_from_status, NULL AS last_error, NULL AS version, NULL AS updated_at,
           NULL AS signal_key, NULL AS signal_timeout, NULL AS signal_payload, NULL AS signal_payload_type,
           NULL AS signal_outcome, NULL AS signal_rejection_reason, NULL AS signal_delivered_at,
           NULL AS signal_delivered_by, NULL AS signal_delivery_id, c.encrypted_payload,
           NULL AS claim_seq, c.row_version, c.execution_target, NULL AS target_missing_since
      FROM scheduler_job c%s
      WHERE c.job_id IN (%s) AND c.terminal_status IS NOT NULL
      ORDER BY c.job_id%s
      """;

  @SuppressWarnings("unchecked")
  public static List<Object[]> lockForArchive(
      EntityManager em, SqlDialectCodec codec, List<UUID> ids) {
    var ordered = ids.stream().distinct().sorted(Comparator.comparing(UUID::toString)).toList();
    // A MySQL terminal row has no queue key. Locking its absence would block retry.
    String hint =
        switch (codec) {
          case MYSQL -> " FORCE INDEX (PRIMARY)";
          case SQLSERVER -> " WITH (UPDLOCK, ROWLOCK)";
          default -> "";
        };
    String result = codec == SqlDialectCodec.POSTGRESQL ? "c.job_result::text" : "c.job_result";
    // Prevent concurrent resurrection between the snapshot and deletion.
    String lock = codec == SqlDialectCodec.SQLSERVER ? "" : " FOR UPDATE";
    List<Object[]> rows = new ArrayList<>(ordered.size());
    for (int start = 0; start < ordered.size(); start += 500) {
      var chunk = ordered.subList(start, Math.min(start + 500, ordered.size()));
      Query query =
          NativeQueries.create(
              em,
              SELECT.formatted(
                  result, hint, String.join(",", Collections.nCopies(chunk.size(), "?")), lock));
      int index = 1;
      for (UUID id : chunk) query.setParameter(index++, codec.uuid(id));
      rows.addAll(query.getResultList());
    }
    for (Object[] row : rows) {
      row[IDX_BACKOFF_POLICY] =
          ArchiveHelper.archivedBackoffPolicy(
              RowValues.uuidOrNull(row[IDX_JOB_ID]),
              RowValues.stringOrNull(row[IDX_BACKOFF_POLICY]));
    }
    return rows;
  }
}
