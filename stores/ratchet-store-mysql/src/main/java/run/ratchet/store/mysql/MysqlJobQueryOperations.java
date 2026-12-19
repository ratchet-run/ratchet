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

import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.QUEUE_PICKED_BY;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jboss.logging.Logger;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.query.ArchiveSearch;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobQueryOperations;
import run.ratchet.store.sql.SqlJobReadOperations;

/**
 * Dashboard-oriented search and count queries over the MySQL hot/cold store.
 *
 * <p>Uses the same LEFT JOIN projection as {@link SqlJobReadOperations} so that {@link
 * MysqlJobRowMapper#hydrateJobEntity} can reconstruct both live and terminal jobs from a single
 * result set. WHERE clause conditions are built with a parameterized {@link StringBuilder}; no
 * user-supplied values are concatenated into SQL strings.
 *
 * <p>When {@link JobFilter#includeArchived()} is true and no filter on fields absent from archives
 * is active, a {@code UNION ALL} pulls matching rows from {@code scheduler_job_archive} into the
 * same result set. The archive projection maps its columns to the same positions as the live
 * hydration SELECT so that the existing row mapper reconstructs archived jobs correctly (with NULL
 * queue fields). Filters on fields absent from archives exclude the archive branch; see {@link
 * ArchiveSearch#includesArchive(JobFilter)}.
 */
final class MysqlJobQueryOperations extends SqlJobQueryOperations {

  private static final Logger log = Logger.getLogger(MysqlJobQueryOperations.class);

  /*
   * Keep this builder dialect-local. It mirrors the PostgreSQL builder in shape, but the
   * common-looking clauses sit next to MySQL-specific hydration columns, trace extraction,
   * byte-array UUID binding, and archive tag hydration rules. The shared executor consumes its SQL and positional bindings.
   */

  /**
   * Archive rows projected to match {@link MysqlJobRowMapper#HYDRATION_SELECT} column positions.
   * NULL placeholders occupy positions whose data is unavailable in the archive.
   *
   * <p>This projection MUST emit exactly the same number of columns as {@code HYDRATION_SELECT}
   * ({@link MysqlJobRowMapper#HYDRATION_COL_COUNT}). The two SELECTs are combined with {@code UNION
   * ALL}; a column-count mismatch is rejected by MySQL before any row is returned, breaking every
   * archive-inclusive search. The leading two NULLs cover {@code payload}/{@code params}, which the
   * archive does not retain.
   */
  // language=MySQL
  private static final String ARCHIVE_PROJECTION =
      """
      a.original_job_id,
      a.job_type,
      a.priority,
      a.max_retries,
      a.backoff_policy,
      a.backoff_param_ms,
      a.timeout_sec,
      a.cron_expr,
      a.zone_id,
      NULL,
      NULL,
      a.target_class,
      a.method_name,
      NULL,
      a.business_key,
      NULL,
      NULL,
      NULL,
      a.depended_on,
      a.superseded_by,
      a.original_created_at,
      NULL,
      a.final_status,
      a.final_error,
      a.total_attempts,
      a.completion_time,
      a.first_execution_time,
      NULL,
      a.total_execution_time_ms,
      a.queue_wait_ms,
      a.job_result,
      a.result_type,
      NULL,
      NULL,
      NULL,
      a.original_scheduled_time,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      a.archived_at,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      NULL,
      0,
      NULL,
      NULL,
      NULL\
      """;

  private static final int MAX_IN_CLAUSE = 1000;

  MysqlJobQueryOperations(
      MysqlStoreContext ctx, MysqlJobRowMapper mapper, MysqlTagOperations tags) {
    super(
        ctx,
        SqlDialectCodec.MYSQL,
        ArchiveTags.RETAINED_ROWS_ONLY,
        PlanningErrors.TRANSLATE,
        MysqlJobRowMapper.HYDRATION_SELECT,
        mapper::hydrateJobEntity,
        tags::hydrateTagsBatch);
  }

  // ── WHERE clause builder ────────────────────────────────────────────────

  private static void appendInstantGte(
      String col, Instant value, StringBuilder where, List<Object> params) {
    if (value == null) {
      return;
    }
    and(where, col + " >= ?");
    params.add(Timestamp.from(value));
  }

  private static void appendInstantLt(
      String col, Instant value, StringBuilder where, List<Object> params) {
    if (value == null) {
      return;
    }
    and(where, col + " < ?");
    params.add(Timestamp.from(value));
  }

  @Override
  protected String retrySql(JobFilter filter, int limit, List<Object> params) {
    String where = buildWhere(filter, params);
    String eligibility =
        """
          c.job_type <> 'BATCH_PARENT'
          AND (c.job_type <> 'BATCH_CHILD' OR (EXISTS (
            SELECT 1 FROM scheduler_batch b
            WHERE b.batch_id = c.depends_on AND b.completion_processed = 0)
            AND EXISTS (SELECT 1 FROM scheduler_job_queue p
              WHERE p.job_id = c.depends_on AND p.status IN ('PENDING','PAUSED'))))
          """;
    return "SELECT c.job_id "
        + HYDRATION_FROM
        + where
        + (where.isBlank() ? " WHERE " : " AND ")
        + eligibility
        + buildOrderBy(filter)
        + " LIMIT "
        + Math.min(limit, MAX_IN_CLAUSE);
  }

  @Override
  protected int searchOffset(JobFilter filter, int offset) {
    try {
      return matchingCursor(filter) == null ? offset : 0;
    } catch (IllegalArgumentException ignored) {
      // The WHERE builder reports undecodable cursors and omits their seek predicate.
      return offset;
    }
  }

  private static JobQueryCursor matchingCursor(JobFilter filter) {
    if (filter == null || filter.cursor() == null) {
      return null;
    }
    JobQueryCursor cursor = JobQueryCursor.decode(filter.cursor());
    return cursor.matchesFilterSort(filter) ? cursor : null;
  }

  @Override
  protected String buildWhere(JobFilter filter, List<Object> params) {
    if (filter == null) {
      return "";
    }
    StringBuilder where = new StringBuilder();

    appendStatusCondition(filter, where, params);
    appendJobTypeCondition(filter, where, params);
    appendPriorityCondition(filter, where, params);
    appendStringEq("c.business_key", filter.businessKey(), where, params);
    appendStringEq("c.idempotency_key", filter.idempotencyKey(), where, params);
    appendStringEq("c.target_class", filter.targetClass(), where, params);
    appendStringEq("c.caller_principal", filter.callerPrincipal(), where, params);
    if (filter.pickedBy() != null && !filter.pickedBy().isEmpty()) {
      var owner = SqlDialectCodec.MYSQL.exactTextKey(QUEUE_PICKED_BY, filter.pickedBy());
      and(where, owner.sql());
      params.addAll(owner.parameters());
    }
    appendStringEq("c.resource_name", filter.resourceName(), where, params);
    appendStringEq("c.trace_id_extracted", filter.traceCorrelationId(), where, params);
    appendParentJobId(filter, where, params);
    appendTagCondition(filter, where, params);
    appendPropertyConditions(filter, where, params);
    appendInstantGte("c.created_at", filter.createdAfter(), where, params);
    appendInstantLt("c.created_at", filter.createdBefore(), where, params);
    appendInstantGte(
        "COALESCE(q.scheduled_time, c.execution_start_time)",
        filter.scheduledAfter(),
        where,
        params);
    appendInstantLt(
        "COALESCE(q.scheduled_time, c.execution_start_time)",
        filter.scheduledBefore(),
        where,
        params);
    appendInstantGte(
        "COALESCE(q.updated_at, c.terminated_at, c.created_at)",
        filter.updatedAfter(),
        where,
        params);
    appendCursorCondition(filter, where, params);

    if (where.length() == 0) {
      return "";
    }
    return " WHERE " + where;
  }

  /** Builds a WHERE clause restricted to columns available in {@code scheduler_job_archive}. */
  @Override
  protected String buildArchiveWhere(JobFilter filter, List<Object> params) {
    if (filter == null) {
      return "";
    }
    StringBuilder where = new StringBuilder();

    appendArchiveStatusCondition(filter, where, params);
    appendArchiveJobTypeCondition(filter, where, params);
    appendArchivePriorityCondition(filter, where, params);
    appendStringEq("a.business_key", filter.businessKey(), where, params);
    appendStringEq("a.target_class", filter.targetClass(), where, params);
    appendArchiveParentJobId(filter, where, params);
    appendInstantGte("a.original_created_at", filter.createdAfter(), where, params);
    appendInstantLt("a.original_created_at", filter.createdBefore(), where, params);
    appendInstantGte("a.original_scheduled_time", filter.scheduledAfter(), where, params);
    appendInstantLt("a.original_scheduled_time", filter.scheduledBefore(), where, params);
    appendInstantGte("a.archived_at", filter.updatedAfter(), where, params);
    appendArchiveCursorCondition(filter, where, params);

    return where.length() == 0 ? "" : " WHERE " + where;
  }

  @Override
  protected String archiveCountSql(String liveWhere, String archiveWhere) {
    return "SELECT COUNT(*) FROM (SELECT 1 "
        + HYDRATION_FROM
        + liveWhere
        + " UNION ALL SELECT 1 FROM scheduler_job_archive a"
        + archiveWhere
        + ") AS combined";
  }

  @Override
  protected String buildUnionSearchSql(
      JobFilter filter, List<Object> params, int limit, int offset) {
    List<Object> liveParams = new ArrayList<>();
    String liveWhere = buildWhere(filter, liveParams);
    List<Object> archiveParams = new ArrayList<>();
    String archiveWhere = buildArchiveWhere(filter, archiveParams);
    params.addAll(liveParams);
    params.addAll(archiveParams);

    int sortPos = unionSortColumnPosition(filter);
    String dir = (filter != null && filter.sortAscending()) ? "ASC" : "DESC";

    return "SELECT * FROM ("
        + "SELECT "
        + MysqlJobRowMapper.HYDRATION_SELECT
        + ", COALESCE(q.status, c.terminal_status) AS sort_status, COALESCE(q.scheduled_time,"
        + " c.execution_start_time, c.created_at) AS sort_scheduled_time, COALESCE(q.updated_at,"
        + " c.terminated_at, c.created_at) AS sort_updated_at, 0 AS archived_row "
        + HYDRATION_FROM
        + liveWhere
        + " UNION ALL "
        + "SELECT "
        + ARCHIVE_PROJECTION
        + ", a.final_status, a.original_scheduled_time, a.archived_at, 1"
        + " FROM scheduler_job_archive a"
        + archiveWhere
        + ") AS combined"
        + " ORDER BY "
        + sortPos
        + " "
        + dir
        + ", "
        + POS_JOB_ID
        + " ASC"
        + " LIMIT "
        + limit
        + " OFFSET "
        + offset;
  }

  private void appendStatusCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    Set<JobStatus> statuses = filter.statuses();
    if (statuses == null || statuses.isEmpty()) {
      return;
    }
    Set<JobStatus> live = EnumSet.noneOf(JobStatus.class);
    Set<JobStatus> terminal = EnumSet.noneOf(JobStatus.class);
    for (JobStatus s : statuses) {
      if (MysqlJobRowMapper.isLiveStatus(s)) {
        live.add(s);
      } else {
        terminal.add(s);
      }
    }

    if (!live.isEmpty() && !terminal.isEmpty()) {
      String livePh = placeholders(live.size());
      String termPh = placeholders(terminal.size());
      and(
          where,
          "("
              + statusInCondition("q.status", livePh)
              + " OR (q.job_id IS NULL AND "
              + statusInCondition("c.terminal_status", termPh)
              + "))");
      addStatusParams(live, params);
      addStatusParams(terminal, params);
    } else if (!live.isEmpty()) {
      and(where, statusInCondition("q.status", placeholders(live.size())));
      addStatusParams(live, params);
    } else {
      and(
          where,
          "(q.job_id IS NULL AND "
              + statusInCondition("c.terminal_status", placeholders(terminal.size()))
              + ")");
      addStatusParams(terminal, params);
    }
  }

  private void appendArchiveStatusCondition(
      JobFilter filter, StringBuilder where, List<Object> params) {
    Set<JobStatus> statuses = filter.statuses();
    if (statuses == null || statuses.isEmpty()) {
      return;
    }
    // Archive only contains terminal statuses; filter to the terminal subset
    Set<JobStatus> terminal = terminalStatuses(statuses);
    if (terminal.isEmpty()) {
      // Caller wants only live statuses; exclude all archive rows
      and(where, "1 = 0");
      return;
    }
    and(where, statusInCondition("a.final_status", placeholders(terminal.size())));
    addStatusParams(terminal, params);
  }

  private void appendJobTypeCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    appendJobTypeCondition(filter, "c.job_type", where, params);
  }

  // ── ORDER BY builder ────────────────────────────────────────────────────

  private void appendArchiveJobTypeCondition(
      JobFilter filter, StringBuilder where, List<Object> params) {
    appendJobTypeCondition(filter, "a.job_type", where, params);
  }

  private void appendJobTypeCondition(
      JobFilter filter, String column, StringBuilder where, List<Object> params) {
    Set<JobType> types = filter.types();
    if (types == null || types.isEmpty()) {
      return;
    }
    List<String> execTypeNames =
        Stream.of(JobExecutionType.values())
            .filter(e -> types.contains(e.toPublicType()))
            .map(Enum::name)
            .collect(Collectors.toList());
    if (execTypeNames.isEmpty()) {
      return;
    }
    and(where, column + " IN (" + placeholders(execTypeNames.size()) + ")");
    params.addAll(execTypeNames);
  }

  private void appendPriorityCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    appendPriorityCondition(filter, "c.priority", where, params);
  }

  private void appendArchivePriorityCondition(
      JobFilter filter, StringBuilder where, List<Object> params) {
    appendPriorityCondition(filter, "a.priority", where, params);
  }

  private void appendPriorityCondition(
      JobFilter filter, String column, StringBuilder where, List<Object> params) {
    Set<JobPriority> priorities = filter.priorities();
    if (priorities == null || priorities.isEmpty()) {
      return;
    }
    and(where, column + " IN (" + placeholders(priorities.size()) + ")");
    priorities.stream().map(JobPriority::persistedCode).forEach(params::add);
  }

  private static Set<JobStatus> terminalStatuses(Set<JobStatus> statuses) {
    return statuses.stream()
        .filter(s -> !MysqlJobRowMapper.isLiveStatus(s))
        .collect(Collectors.toCollection(() -> EnumSet.noneOf(JobStatus.class)));
  }

  private static String statusInCondition(String column, String placeholders) {
    return column + " IN (" + placeholders + ")";
  }

  private static void addStatusParams(Set<JobStatus> statuses, List<Object> params) {
    statuses.stream().map(JobStatus::name).forEach(params::add);
  }

  // ── Helpers ─────────────────────────────────────────────────────────────

  private void appendParentJobId(JobFilter filter, StringBuilder where, List<Object> params) {
    UUID parentJobId = filter.parentJobId();
    if (parentJobId == null) {
      return;
    }
    and(where, "c.depends_on = ?");
    params.add(UuidByteArrayConverter.toBytes(parentJobId));
  }

  private void appendArchiveParentJobId(
      JobFilter filter, StringBuilder where, List<Object> params) {
    UUID parentJobId = filter.parentJobId();
    if (parentJobId == null) {
      return;
    }
    and(where, "a.depended_on = ?");
    params.add(UuidByteArrayConverter.toBytes(parentJobId));
  }

  private void appendPropertyConditions(
      JobFilter filter, StringBuilder where, List<Object> params) {
    Map<String, Set<String>> propertyFilters = filter.propertyFilters();
    if (propertyFilters == null || propertyFilters.isEmpty()) {
      return;
    }
    // One EXISTS per key (AND across keys); IN over the allowed values, served by the
    // (property_key, value) index on scheduler_job_properties.
    for (Map.Entry<String, Set<String>> entry : propertyFilters.entrySet()) {
      and(
          where,
          "EXISTS (SELECT 1 FROM scheduler_job_properties p"
              + " WHERE p.job_id = c.job_id AND p.property_key = ? AND p.value IN ("
              + placeholders(entry.getValue().size())
              + "))");
      params.add(entry.getKey());
      params.addAll(entry.getValue());
    }
  }

  private void appendTagCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    Set<String> filterTags = filter.tags();
    if (filterTags == null || filterTags.isEmpty()) {
      return;
    }
    // ANY-of match: job must have at least one of the specified tags
    and(
        where,
        "c.job_id IN (SELECT job_id FROM scheduler_job_tag WHERE tag IN ("
            + placeholders(filterTags.size())
            + "))");
    params.addAll(filterTags);
  }

  private void appendCursorCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    try {
      JobQueryCursor c = matchingCursor(filter);
      if (c == null) {
        return;
      }
      String sortCol = sortColumn(c.sortField());
      String op = filter.sortAscending() ? ">" : "<";
      and(where, "(" + sortCol + " " + op + " ? OR (" + sortCol + " = ? AND c.job_id > ?))");
      Object sortVal = parseSortValue(c);
      params.add(sortVal);
      params.add(sortVal);
      params.add(UuidByteArrayConverter.toBytes(c.jobId()));
    } catch (IllegalArgumentException | DateTimeParseException e) {
      log.warnf(e, "Ignoring malformed job-query cursor; falling back to offset pagination");
    }
  }

  private void appendArchiveCursorCondition(
      JobFilter filter, StringBuilder where, List<Object> params) {
    try {
      JobQueryCursor c = matchingCursor(filter);
      if (c == null) {
        return;
      }
      String sortCol = archiveSortColumn(c.sortField());
      String op = filter.sortAscending() ? ">" : "<";
      and(
          where,
          "(" + sortCol + " " + op + " ? OR (" + sortCol + " = ? AND a.original_job_id > ?))");
      Object sortVal = parseSortValue(c);
      params.add(sortVal);
      params.add(sortVal);
      params.add(UuidByteArrayConverter.toBytes(c.jobId()));
    } catch (IllegalArgumentException | DateTimeParseException e) {
      log.warnf(
          e, "Ignoring malformed archive job-query cursor; falling back to offset pagination");
    }
  }
}
