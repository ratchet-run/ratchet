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
package run.ratchet.store.sqlserver;

import static run.ratchet.store.spi.JobQueryStore.MAX_SEARCH_FETCH_LIMIT;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.query.ArchiveSearch;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.sql.SqlOperations;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.store.util.RowValues;

/**
 * Dashboard-oriented search and count queries over the SQL Server store.
 *
 * <p>Uses the same LEFT JOIN projection as {@link SqlserverJobReadOperations} so that {@link
 * SqlserverJobRowMapper#hydrate} can reconstruct both live and terminal jobs from a single result
 * set. WHERE clause conditions are built with a parameterized {@link StringBuilder}; no
 * user-supplied values are concatenated into SQL strings.
 *
 * <p>When {@link JobFilter#includeArchived()} is true and no filter on fields absent from archives
 * is active, a {@code UNION ALL} pulls matching rows from {@code scheduler_job_archive} into the
 * same result set. See MySQL counterpart for column-mapping details; the SQL Server projection is
 * identical in structure.
 */
final class SqlserverJobQueryOperations implements SqlOperations.Queries {

  /*
   * Keep this builder dialect-local. It mirrors the MySQL builder in shape, but the common-looking
   * clauses sit next to SQL Server-specific hydration columns, trace JSON extraction, archive UNION
   * positions, and native UUID binding. Limit future sharing to small pure helpers with contract
   * tests.
   */

  // language=SQL Server
  private static final String HYDRATION_FROM =
      """
      FROM scheduler_job c
      LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
      """;

  /**
   * Archive rows projected to match {@link SqlserverJobRowMapper#hydrationSelect()} column
   * positions. NULL placeholders occupy columns not present in the archive.
   *
   * <p>This projection MUST emit exactly the same number of columns as {@code hydrationSelect()}.
   * The two SELECTs are combined with {@code UNION ALL}; a column-count mismatch is rejected by SQL
   * Server before any row is returned, breaking every archive-inclusive search. The leading two
   * NULLs cover {@code payload}/{@code params}, which the archive does not retain.
   */
  // language=SQL Server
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
      NULL\
      """;

  private static final int MAX_RESULT_LIMIT = 1000;

  /*
   * SQL Server allows ORDER BY by output-column position after UNION. These constants are mapped
   * to SqlserverJobRowMapper.hydrationSelect()/ARCHIVE_PROJECTION positions, which must stay in
   * lock-step. They are internal constants, not caller input; dynamic ORDER BY text is bounded to
   * this mapping plus ASC/DESC derived from a boolean.
   */
  private static final int POS_JOB_ID = 1;
  private static final int POS_PRIORITY = 3;
  private static final int POS_CREATED_AT = 21;
  private static final int POS_TERMINAL_STATUS = SqlserverJobRowMapper.HYDRATION_COL_COUNT + 1;
  private static final int POS_Q_SCHEDULED_TIME = POS_TERMINAL_STATUS + 1;
  private static final int POS_Q_UPDATED_AT = POS_Q_SCHEDULED_TIME + 1;

  private final SqlserverStoreContext ctx;
  private final SqlserverTagOperations tags;

  SqlserverJobQueryOperations(SqlserverStoreContext ctx, SqlserverTagOperations tags) {
    this.ctx = ctx;
    this.tags = tags;
  }

  private static Object parseSortValue(JobQueryCursor cursor) {
    return switch (cursor.sortField()) {
      case CREATED_AT, SCHEDULED_TIME, UPDATED_AT ->
          Timestamp.from(Instant.parse(cursor.sortValue()));
      case PRIORITY -> Integer.parseInt(cursor.sortValue());
      case STATUS -> cursor.sortValue();
    };
  }

  private static ParsedCursor parseCursor(JobFilter filter) {
    if (filter == null || filter.cursor() == null) {
      return null;
    }
    try {
      JobQueryCursor cursor = JobQueryCursor.decode(filter.cursor());
      if (!cursor.matchesFilterSort(filter)) {
        // Cursor was minted for a different sort field/direction; seeking on it while ORDER BY
        // uses the live sort would skip or repeat rows. Fall back to offset pagination instead.
        return null;
      }
      return new ParsedCursor(cursor, parseSortValue(cursor));
    } catch (IllegalArgumentException | DateTimeParseException ignored) {
      return null;
    }
  }

  private static void appendStringEq(
      String col, String value, StringBuilder where, List<Object> params) {
    if (value == null || value.isEmpty()) {
      return;
    }
    and(where, col + " = ?");
    params.add(value);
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

  private static String buildOrderBy(JobFilter filter) {
    if (filter == null) {
      return " ORDER BY c.created_at DESC, c.job_id ASC";
    }
    JobQuerySortField field =
        filter.sortField() != null ? filter.sortField() : JobQuerySortField.CREATED_AT;
    String dir = filter.sortAscending() ? "ASC" : "DESC";
    return " ORDER BY " + sortColumn(field) + " " + dir + ", c.job_id ASC";
  }

  private static String sortColumn(JobQuerySortField field) {
    return switch (field) {
      case CREATED_AT -> "c.created_at";
      case SCHEDULED_TIME -> "COALESCE(q.scheduled_time, c.execution_start_time, c.created_at)";
      case UPDATED_AT -> "COALESCE(q.updated_at, c.terminated_at, c.created_at)";
      case PRIORITY -> "c.priority";
      case STATUS -> "COALESCE(q.status, c.terminal_status)";
    };
  }

  private static String archiveSortColumn(JobQuerySortField field) {
    return switch (field) {
      case CREATED_AT -> "a.original_created_at";
      case SCHEDULED_TIME -> "a.original_scheduled_time";
      case UPDATED_AT -> "a.archived_at";
      case PRIORITY -> "a.priority";
      case STATUS -> "a.final_status";
    };
  }

  private static int unionSortColumnPosition(JobFilter filter) {
    JobQuerySortField field =
        (filter == null || filter.sortField() == null)
            ? JobQuerySortField.CREATED_AT
            : filter.sortField();
    return switch (field) {
      case CREATED_AT -> POS_CREATED_AT;
      case SCHEDULED_TIME -> POS_Q_SCHEDULED_TIME;
      case UPDATED_AT -> POS_Q_UPDATED_AT;
      case PRIORITY -> POS_PRIORITY;
      case STATUS -> POS_TERMINAL_STATUS;
    };
  }

  /**
   * Decides whether the archive UNION should be appended to the live-row query.
   *
   * <p>Filters on fields absent from archived rows skip the archive to fail closed, including
   * authorization scopes; see {@link ArchiveSearch#includesArchive(JobFilter)}.
   */
  private static boolean useArchive(JobFilter filter) {
    return ArchiveSearch.includesArchive(filter);
  }

  private static void and(StringBuilder where, String condition) {
    if (where.length() > 0) {
      where.append(" AND ");
    }
    where.append(condition);
  }

  private static String placeholders(int count) {
    return "?,".repeat(count - 1) + "?";
  }

  private static void bindParams(Query q, List<Object> params) {
    for (int i = 0; i < params.size(); i++) {
      q.setParameter(i + 1, params.get(i));
    }
  }

  /*
   * LIMIT/OFFSET are concatenated because JPA providers vary in native-query support for binding
   * them. The values are primitive ints computed by this store layer (limit is clamped by caller
   * before use), so they cannot carry SQL tokens.
   */
  private static String limitOffsetClause(int limit, int offset) {
    return " OFFSET " + offset + " ROWS FETCH NEXT " + limit + " ROWS ONLY";
  }

  @SuppressWarnings("unchecked")
  @Override
  public List<UUID> findRetryableFailedJobIds(JobFilter filter, int limit) {
    try {
      List<Object> params = new ArrayList<>();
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
      String sql =
          "SELECT c.job_id "
              + HYDRATION_FROM
              + where
              + (where.isBlank() ? " WHERE " : " AND ")
              + eligibility
              + buildOrderBy(filter)
              + limitOffsetClause(Math.min(limit, MAX_RESULT_LIMIT), 0);
      Query query = NativeQueries.create(ctx.em(), sql);
      bindParams(query, params);
      List<Object> rows = query.getResultList();
      return rows.stream().map(SqlserverJobRowMapper::uuidOrNull).toList();
    } catch (RuntimeException ex) {
      throw ctx.translateTransientStoreException("find retryable failed jobs", ex);
    }
  }

  @SuppressWarnings("unchecked")
  public List<JobEntity> searchJobs(JobFilter filter, int limit, int offset) {
    boolean archive = useArchive(filter);
    int safeLimit = Math.min(limit, MAX_SEARCH_FETCH_LIMIT);
    ParsedCursor cursor = parseCursor(filter);
    // A valid cursor uses keyset pagination, so offset applies only without a usable cursor.
    int effectiveOffset = cursor != null ? 0 : offset;

    List<Object> params = new ArrayList<>();
    String sql;
    if (archive) {
      sql = buildUnionSearchSql(filter, params, safeLimit, effectiveOffset);
    } else {
      sql =
          "SELECT "
              + SqlserverJobRowMapper.hydrationSelect()
              + " "
              + HYDRATION_FROM
              + buildWhere(filter, params)
              + buildOrderBy(filter)
              + limitOffsetClause(safeLimit, effectiveOffset);
    }

    try {
      Query q = NativeQueries.create(ctx.em(), sql);
      bindParams(q, params);
      List<Object[]> rows = q.getResultList();
      List<JobEntity> result = new ArrayList<>(rows.size());
      for (Object[] row : rows) {
        Object[] hydrationRow =
            archive ? Arrays.copyOf(row, SqlserverJobRowMapper.HYDRATION_COL_COUNT) : row;
        JobEntity job = SqlserverJobRowMapper.hydrate(hydrationRow);
        if (job != null) {
          if (archive) {
            // Cursor values must be the same effective values used by the UNION ORDER BY.
            job.setScheduledTime(RowValues.instantOrNull(row[POS_Q_SCHEDULED_TIME - 1]));
            job.setUpdatedAt(RowValues.instantOrNull(row[POS_Q_UPDATED_AT - 1]));
          }
          result.add(job);
        }
      }
      tags.hydrateTagsBatch(result);
      return result;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("search jobs", e);
    }
  }

  public long countJobs(JobFilter filter) {
    boolean archive = useArchive(filter);
    List<Object> params = new ArrayList<>();
    String sql;
    if (archive) {
      sql =
          "SELECT COUNT(*) FROM ("
              + "SELECT 1 AS matching_row "
              + HYDRATION_FROM
              + buildWhere(filter, params)
              + " UNION ALL "
              + "SELECT 1 FROM scheduler_job_archive a"
              + buildArchiveWhere(filter, params)
              + ") AS combined";
    } else {
      // language=SQL Server
      sql = "SELECT COUNT(*) " + HYDRATION_FROM + buildWhere(filter, params);
    }
    try {
      Query q = NativeQueries.create(ctx.em(), sql);
      bindParams(q, params);
      return ((Number) q.getSingleResult()).longValue();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("count jobs", e);
    }
  }

  private String buildWhere(JobFilter filter, List<Object> params) {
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
    appendStringEq("q.picked_by", filter.pickedBy(), where, params);
    appendStringEq("c.resource_name", filter.resourceName(), where, params);
    appendStringEq(
        "JSON_VALUE(c.trace_context, '$.traceparent')", filter.traceCorrelationId(), where, params);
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

  private String buildArchiveWhere(JobFilter filter, List<Object> params) {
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

  private String buildUnionSearchSql(JobFilter filter, List<Object> params, int limit, int offset) {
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
        + SqlserverJobRowMapper.hydrationSelect()
        + ", COALESCE(q.status, c.terminal_status) AS sort_status, COALESCE(q.scheduled_time,"
        + " c.execution_start_time, c.created_at) AS sort_scheduled_time, COALESCE(q.updated_at,"
        + " c.terminated_at, c.created_at) AS sort_updated_at "
        + HYDRATION_FROM
        + liveWhere
        + " UNION ALL "
        + "SELECT "
        + ARCHIVE_PROJECTION
        + ", a.final_status, a.original_scheduled_time, a.archived_at"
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
        + limitOffsetClause(limit, offset);
  }

  private void appendStatusCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    Set<JobStatus> statuses = filter.statuses();
    if (statuses == null || statuses.isEmpty()) {
      return;
    }
    Set<JobStatus> live = EnumSet.noneOf(JobStatus.class);
    Set<JobStatus> terminal = EnumSet.noneOf(JobStatus.class);
    for (JobStatus s : statuses) {
      if (SqlserverJobRowMapper.isLiveStatus(s)) {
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
          "(q.status IN ("
              + livePh
              + ") OR (q.job_id IS NULL AND c.terminal_status IN ("
              + termPh
              + ")))");
      live.stream().map(JobStatus::name).forEach(params::add);
      terminal.stream().map(JobStatus::name).forEach(params::add);
    } else if (!live.isEmpty()) {
      and(where, "q.status IN (" + placeholders(live.size()) + ")");
      live.stream().map(JobStatus::name).forEach(params::add);
    } else {
      and(
          where,
          "(q.job_id IS NULL AND c.terminal_status IN (" + placeholders(terminal.size()) + "))");
      terminal.stream().map(JobStatus::name).forEach(params::add);
    }
  }

  private void appendArchiveStatusCondition(
      JobFilter filter, StringBuilder where, List<Object> params) {
    Set<JobStatus> statuses = filter.statuses();
    if (statuses == null || statuses.isEmpty()) {
      return;
    }
    Set<JobStatus> terminal =
        statuses.stream()
            .filter(s -> !SqlserverJobRowMapper.isLiveStatus(s))
            .collect(Collectors.toCollection(() -> EnumSet.noneOf(JobStatus.class)));
    if (terminal.isEmpty()) {
      and(where, "1 = 0");
      return;
    }
    and(where, "a.final_status IN (" + placeholders(terminal.size()) + ")");
    terminal.stream().map(JobStatus::name).forEach(params::add);
  }

  private void appendJobTypeCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    appendJobTypeCondition("c.job_type", filter.types(), where, params);
  }

  // ── ORDER BY builder ────────────────────────────────────────────────────

  private void appendArchiveJobTypeCondition(
      JobFilter filter, StringBuilder where, List<Object> params) {
    appendJobTypeCondition("a.job_type", filter.types(), where, params);
  }

  private void appendPriorityCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    appendPriorityCondition("c.priority", filter.priorities(), where, params);
  }

  private void appendArchivePriorityCondition(
      JobFilter filter, StringBuilder where, List<Object> params) {
    appendPriorityCondition("a.priority", filter.priorities(), where, params);
  }

  // ── Helpers ─────────────────────────────────────────────────────────────

  private void appendParentJobId(JobFilter filter, StringBuilder where, List<Object> params) {
    UUID parentJobId = filter.parentJobId();
    if (parentJobId == null) {
      return;
    }
    appendUuidEq("c.depends_on", parentJobId, where, params);
  }

  private void appendArchiveParentJobId(
      JobFilter filter, StringBuilder where, List<Object> params) {
    UUID parentJobId = filter.parentJobId();
    if (parentJobId == null) {
      return;
    }
    appendUuidEq("a.depended_on", parentJobId, where, params);
  }

  private void appendJobTypeCondition(
      String column, Set<JobType> types, StringBuilder where, List<Object> params) {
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

  private void appendPriorityCondition(
      String column, Set<JobPriority> priorities, StringBuilder where, List<Object> params) {
    if (priorities == null || priorities.isEmpty()) {
      return;
    }
    and(where, column + " IN (" + placeholders(priorities.size()) + ")");
    priorities.stream().map(JobPriority::persistedCode).forEach(params::add);
  }

  private void appendUuidEq(String column, UUID value, StringBuilder where, List<Object> params) {
    and(where, column + " = ?");
    params.add(UuidByteArrayConverter.toBytes(value));
  }

  private void appendTagCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    Set<String> filterTags = filter.tags();
    if (filterTags == null || filterTags.isEmpty()) {
      return;
    }
    // JobFilter tags use any-tag (OR) semantics: a job matches when it has at least one requested
    // tag. All-tag semantics would need grouped counts or repeated EXISTS predicates.
    and(
        where,
        "c.job_id IN (SELECT job_id FROM scheduler_job_tag WHERE tag IN ("
            + placeholders(filterTags.size())
            + "))");
    params.addAll(filterTags);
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

  private void appendCursorCondition(JobFilter filter, StringBuilder where, List<Object> params) {
    ParsedCursor parsed = parseCursor(filter);
    if (parsed == null) {
      return;
    }
    JobQueryCursor cursor = parsed.cursor();
    String sortCol = sortColumn(cursor.sortField());
    String op = filter.sortAscending() ? ">" : "<";
    and(where, "(" + sortCol + " " + op + " ? OR (" + sortCol + " = ? AND c.job_id > ?))");
    params.add(parsed.sortValue());
    params.add(parsed.sortValue());
    params.add(UuidByteArrayConverter.toBytes(cursor.jobId()));
  }

  private void appendArchiveCursorCondition(
      JobFilter filter, StringBuilder where, List<Object> params) {
    ParsedCursor parsed = parseCursor(filter);
    if (parsed == null) {
      return;
    }
    JobQueryCursor cursor = parsed.cursor();
    String sortCol = archiveSortColumn(cursor.sortField());
    String op = filter.sortAscending() ? ">" : "<";
    and(where, "(" + sortCol + " " + op + " ? OR (" + sortCol + " = ? AND a.original_job_id > ?))");
    params.add(parsed.sortValue());
    params.add(parsed.sortValue());
    params.add(UuidByteArrayConverter.toBytes(cursor.jobId()));
  }

  private record ParsedCursor(JobQueryCursor cursor, Object sortValue) {}
}
