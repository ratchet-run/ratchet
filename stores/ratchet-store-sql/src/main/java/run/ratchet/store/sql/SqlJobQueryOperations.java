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
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.query.ArchiveSearch;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.sql.SqlJobReadOperations.MappedRow;
import run.ratchet.store.util.RowValues;

/** Executes dashboard searches and retry selection with the installed dialect's filter builder. */
public abstract class SqlJobQueryOperations implements SqlOperations.Queries {
  protected static final String HYDRATION_FROM =
      """
      FROM scheduler_job c
      LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
      """;

  // SQL UNION sort positions are one-based. The sort fields follow the hydrated job columns.
  protected static final int POS_JOB_ID = 1;
  private static final int POS_PRIORITY = 3;
  private static final int POS_CREATED_AT = 21;
  private static final int POS_TERMINAL_STATUS = AbstractJobRowMapper.HYDRATION_COL_COUNT + 1;
  private static final int POS_Q_SCHEDULED_TIME = POS_TERMINAL_STATUS + 1;
  private static final int POS_Q_UPDATED_AT = POS_Q_SCHEDULED_TIME + 1;
  private static final int POS_ARCHIVED_ROW = POS_Q_UPDATED_AT + 1;

  /** Archive UNION layouts either expose the source of each row or load tags for all rows. */
  protected enum ArchiveTags {
    RETAINED_ROWS_ONLY,
    ALL_ROWS
  }

  /** Controls whether errors while building search and count SQL are translated by the store. */
  protected enum PlanningErrors {
    TRANSLATE,
    PROPAGATE
  }

  private final ArchiveTags archiveTags;
  private final PlanningErrors planningErrors;
  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final String projection;
  private final Function<Object[], JobEntity> hydrate;
  private final Consumer<List<JobEntity>> loadTags;

  protected SqlJobQueryOperations(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      ArchiveTags archiveTags,
      PlanningErrors planningErrors,
      String projection,
      Function<Object[], JobEntity> hydrate,
      Consumer<List<JobEntity>> loadTags) {
    this.archiveTags = archiveTags;
    this.planningErrors = planningErrors;
    this.ctx = ctx;
    this.codec = codec;
    this.projection = projection;
    this.hydrate = hydrate;
    this.loadTags = loadTags;
  }

  protected abstract String buildWhere(JobFilter filter, List<Object> params);

  protected abstract String buildArchiveWhere(JobFilter filter, List<Object> params);

  protected abstract String buildUnionSearchSql(
      JobFilter filter, List<Object> params, int limit, int offset);

  protected abstract int searchOffset(JobFilter filter, int offset);

  protected abstract String retrySql(JobFilter filter, int limit, List<Object> params);

  private record Search(String sql, List<Object> params, boolean includesArchive) {}

  @Override
  public List<JobEntity> searchJobs(JobFilter filter, int limit, int offset) {
    Search search = planSearch(filter, limit, offset);
    return translated(
        "search jobs",
        () -> searchRows(search, row -> new MappedRow(hydrate.apply(row), null), MappedRow::job));
  }

  @Override
  public List<StoredJob> searchStoredJobs(JobFilter filter, int limit, int offset) {
    Search search = planSearch(filter, limit, offset);
    return translated(
        "search jobs",
        () ->
            searchRows(
                search,
                row -> SqlJobReadOperations.readStoredJob(row, hydrate),
                MappedRow::storedJob));
  }

  private Search planSearch(JobFilter filter, int limit, int offset) {
    return prepare(
        "search jobs",
        () -> {
          boolean archive = ArchiveSearch.includesArchive(filter);
          int safeLimit = Math.min(limit, JobQueryStore.MAX_SEARCH_FETCH_LIMIT);
          int effectiveOffset = searchOffset(filter, offset);
          List<Object> params = new ArrayList<>();
          String sql =
              archive
                  ? buildUnionSearchSql(filter, params, safeLimit, effectiveOffset)
                  : "SELECT "
                      + projection
                      + " "
                      + HYDRATION_FROM
                      + buildWhere(filter, params)
                      + buildOrderBy(filter)
                      + limitOffsetClause(safeLimit, effectiveOffset);
          return new Search(sql, params, archive);
        });
  }

  @SuppressWarnings("unchecked")
  private <T> List<T> searchRows(
      Search search, Function<Object[], MappedRow> mapper, Function<MappedRow, T> finish) {
    List<Object[]> rows = query(search.sql(), search.params()).getResultList();
    List<MappedRow> result = new ArrayList<>(rows.size());
    boolean archiveMarker = archiveTags == ArchiveTags.RETAINED_ROWS_ONLY;
    List<JobEntity> tagged = new ArrayList<>(rows.size());
    for (Object[] row : rows) {
      MappedRow mapped =
          mapper.apply(
              search.includesArchive()
                  ? Arrays.copyOf(row, AbstractJobRowMapper.HYDRATION_COL_COUNT)
                  : row);
      JobEntity job = mapped.job();
      if (job == null) {
        continue;
      }
      if (search.includesArchive()) {
        job.setScheduledTime(RowValues.instantOrNull(row[POS_Q_SCHEDULED_TIME - 1]));
        job.setUpdatedAt(RowValues.instantOrNull(row[POS_Q_UPDATED_AT - 1]));
      }
      if (!archiveMarker
          || !search.includesArchive()
          || !RowValues.booleanOrFalse(row[POS_ARCHIVED_ROW - 1])) {
        tagged.add(job);
      }
      result.add(mapped);
    }
    loadTags.accept(tagged);
    List<T> jobs = new ArrayList<>(result.size());
    for (MappedRow row : result) jobs.add(finish.apply(row));
    return jobs;
  }

  @Override
  public long countJobs(JobFilter filter) {
    List<Object> params = new ArrayList<>();
    String sql = prepare("count jobs", () -> countSql(filter, params));
    return translated(
        "count jobs", () -> ((Number) query(sql, params).getSingleResult()).longValue());
  }

  private String countSql(JobFilter filter, List<Object> params) {
    if (!ArchiveSearch.includesArchive(filter)) {
      return "SELECT COUNT(*) " + HYDRATION_FROM + buildWhere(filter, params);
    }
    String liveWhere = buildWhere(filter, params);
    String archiveWhere = buildArchiveWhere(filter, params);
    return archiveCountSql(liveWhere, archiveWhere);
  }

  protected abstract String archiveCountSql(String liveWhere, String archiveWhere);

  @Override
  @SuppressWarnings("unchecked")
  public List<UUID> findRetryableFailedJobIds(JobFilter filter, int limit) {
    return translated(
        "find retryable failed jobs",
        () -> {
          List<Object> params = new ArrayList<>();
          String sql = retrySql(filter, limit, params);
          List<Object> rows = query(sql, params).getResultList();
          return rows.stream().map(RowValues::uuidOrNull).toList();
        });
  }

  private Query query(String sql, List<Object> params) {
    Query query = NativeQueries.create(ctx.em(), sql);
    for (int i = 0; i < params.size(); i++) {
      query.setParameter(i + 1, params.get(i));
    }
    return query;
  }

  private <T> T prepare(String operation, Supplier<T> buildSql) {
    if (planningErrors == PlanningErrors.PROPAGATE) {
      return buildSql.get();
    }
    return translated(operation, buildSql);
  }

  private <T> T translated(String operation, Supplier<T> call) {
    try {
      return call.get();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException(operation, e);
    }
  }

  protected final String limitOffsetClause(int limit, int offset) {
    return codec.limitOffsetClause(limit, offset);
  }

  protected static Object parseSortValue(JobQueryCursor cursor) {
    return switch (cursor.sortField()) {
      case CREATED_AT, SCHEDULED_TIME, UPDATED_AT ->
          Timestamp.from(Instant.parse(cursor.sortValue()));
      case PRIORITY -> Integer.parseInt(cursor.sortValue());
      case STATUS -> cursor.sortValue();
    };
  }

  protected static String buildOrderBy(JobFilter filter) {
    if (filter == null) {
      return " ORDER BY c.created_at DESC, c.job_id ASC";
    }
    JobQuerySortField field =
        filter.sortField() != null ? filter.sortField() : JobQuerySortField.CREATED_AT;
    String dir = filter.sortAscending() ? "ASC" : "DESC";
    return " ORDER BY " + sortColumn(field) + " " + dir + ", c.job_id ASC";
  }

  protected static String sortColumn(JobQuerySortField field) {
    return switch (field) {
      case CREATED_AT -> "c.created_at";
      case SCHEDULED_TIME -> "COALESCE(q.scheduled_time, c.execution_start_time, c.created_at)";
      case UPDATED_AT -> "COALESCE(q.updated_at, c.terminated_at, c.created_at)";
      case PRIORITY -> "c.priority";
      case STATUS -> "COALESCE(q.status, c.terminal_status)";
    };
  }

  protected static String archiveSortColumn(JobQuerySortField field) {
    return switch (field) {
      case CREATED_AT -> "a.original_created_at";
      case SCHEDULED_TIME -> "a.original_scheduled_time";
      case UPDATED_AT -> "a.archived_at";
      case PRIORITY -> "a.priority";
      case STATUS -> "a.final_status";
    };
  }

  protected static int unionSortColumnPosition(JobFilter filter) {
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

  protected static void and(StringBuilder where, String condition) {
    if (where.length() > 0) {
      where.append(" AND ");
    }
    where.append(condition);
  }

  protected static String placeholders(int count) {
    return "?,".repeat(count - 1) + "?";
  }

  protected static void appendStringEq(
      String col, String value, StringBuilder where, List<Object> params) {
    if (value == null || value.isEmpty()) {
      return;
    }
    and(where, col + " = ?");
    params.add(value);
  }
}
