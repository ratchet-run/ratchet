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

import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import run.ratchet.api.JobStatus;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.util.RowValues;

/** Projection of a candidate row, decoded after the dialect's claim strategy selects it. */
public final class SqlClaimRow {

  private final Object[] values;

  public SqlClaimRow(Object[] values) {
    this.values = Objects.requireNonNull(values, "values");
  }

  public static String selectClause() {
    return ClaimColumn.selectClause();
  }

  public static List<String> columnNames() {
    return ClaimColumn.names();
  }

  public static Map<String, Integer> columnIndexes() {
    return ClaimColumn.indexesByName();
  }

  /** Builds the returned claim when the strategy computes the sequence from the locked row. */
  public JobClaimDto toClaim(UUID jobId, String nodeId, Instant now) {
    return toClaim(jobId, nodeId, now, 0L, true);
  }

  /** Builds the returned claim when the strategy already has the acknowledged sequence. */
  public JobClaimDto toClaim(UUID jobId, String nodeId, Instant now, long updatedClaimSeq) {
    return toClaim(jobId, nodeId, now, updatedClaimSeq, false);
  }

  private JobClaimDto toClaim(
      UUID jobId, String nodeId, Instant now, long updatedClaimSeq, boolean incrementSelectedSeq) {
    return new JobClaimDto(
        jobId,
        JobStatus.RUNNING,
        JobExecutionType.valueOf((String) value(ClaimColumn.JOB_TYPE)),
        RowValues.safeJobPriority(number(ClaimColumn.PRIORITY).intValue()),
        RowValues.instantOrNull(value(ClaimColumn.SCHEDULED_TIME)),
        number(ClaimColumn.VERSION).intValue(),
        number(ClaimColumn.TIMEOUT_SEC).intValue(),
        nodeId,
        now,
        (String) value(ClaimColumn.BUSINESS_KEY),
        number(ClaimColumn.ATTEMPTS).intValue(),
        number(ClaimColumn.MAX_RETRIES).intValue(),
        (String) value(ClaimColumn.EXECUTION_TARGET),
        RowValues.uuidOrNull(value(ClaimColumn.DEPENDS_ON)),
        incrementSelectedSeq ? claimSeq() + 1 : updatedClaimSeq);
  }

  public UUID jobId() {
    return RowValues.uuidOrNull(value(ClaimColumn.JOB_ID));
  }

  public long claimSeq() {
    return number(ClaimColumn.CLAIM_SEQ).longValue();
  }

  private Number number(ClaimColumn column) {
    return (Number) value(column);
  }

  private Object value(ClaimColumn column) {
    return values[column.ordinal()];
  }

  private enum ClaimColumn {
    JOB_ID("job_id"),
    STATUS("status"),
    JOB_TYPE("job_type"),
    PRIORITY("priority"),
    SCHEDULED_TIME("scheduled_time"),
    VERSION("version"),
    TIMEOUT_SEC("timeout_sec"),
    PICKED_BY("picked_by"),
    PICKED_AT("picked_at"),
    BUSINESS_KEY("business_key"),
    ATTEMPTS("attempts"),
    MAX_RETRIES("max_retries"),
    EXECUTION_TARGET("execution_target"),
    DEPENDS_ON("depends_on"),
    CLAIM_SEQ("claim_seq");

    private final String sqlName;

    ClaimColumn(String sqlName) {
      this.sqlName = sqlName;
    }

    static String selectClause() {
      return Arrays.stream(values())
          .map(ClaimColumn::selectExpression)
          .collect(Collectors.joining(", "));
    }

    static List<String> names() {
      return Arrays.stream(values()).map(ClaimColumn::sqlName).toList();
    }

    static Map<String, Integer> indexesByName() {
      Map<String, Integer> indexes = new HashMap<>(values().length);
      for (ClaimColumn column : values()) {
        indexes.put(column.sqlName(), column.ordinal());
      }
      return Map.copyOf(indexes);
    }

    String sqlName() {
      return sqlName;
    }

    String selectExpression() {
      if (this == DEPENDS_ON) {
        // Project the immutable cold parent pointer without joining it into the locking query.
        return "(SELECT cold_job.depends_on FROM scheduler_job cold_job"
            + " WHERE cold_job.job_id = scheduler_job_queue.job_id) AS depends_on";
      }
      return sqlName;
    }
  }
}
