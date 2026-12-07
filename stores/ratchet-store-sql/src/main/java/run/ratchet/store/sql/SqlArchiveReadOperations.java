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
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.ArchiveParameterBinder;
import run.ratchet.store.util.ArchiveQuerySupport;
import run.ratchet.store.util.ArchiveRowMapper;
import run.ratchet.store.util.RowValues;

/** Reads archived job snapshots using the dialect's row-limit clauses. */
public final class SqlArchiveReadOperations {

  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final String findArchivedJobSql;
  private final String searchOrderAndLimit;

  public SqlArchiveReadOperations(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      String findArchivedJobSql,
      String searchLimitClause) {
    this.ctx = ctx;
    this.codec = codec;
    this.findArchivedJobSql = findArchivedJobSql;
    this.searchOrderAndLimit = "ORDER BY archived_at DESC " + searchLimitClause;
  }

  @SuppressWarnings("SqlSourceToSinkFlow")
  public Optional<ArchivedJobEntity> findArchivedJob(UUID originalJobId) {
    Objects.requireNonNull(originalJobId, "originalJobId");
    try {
      Query query = NativeQueries.create(ctx.em(), findArchivedJobSql);
      query.setParameter(1, codec.uuid(originalJobId));
      @SuppressWarnings("unchecked")
      List<Object[]> rows = query.getResultList();
      return rows.stream()
          .findFirst()
          .map(row -> ArchiveRowMapper.map(row, RowValues::instantOrNull));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find archived job", e);
    }
  }

  // The selected columns and pagination clause are store constants. Filters are JDBC parameters.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public List<ArchivedJobEntity> findArchivedJobs(
      String targetClass, String businessKey, Instant from, Instant to, int limit) {
    try {
      var searchQuery =
          ArchiveQuerySupport.buildFindArchivedJobsQuery(
              ArchiveParameterBinder.ARCHIVE_COLUMNS, targetClass, businessKey, from, to, limit);
      String sql =
          searchQuery.sql().replace("ORDER BY archived_at DESC LIMIT ?", searchOrderAndLimit);
      Query query = NativeQueries.create(ctx.em(), sql);
      ArchiveQuerySupport.bindParameters(query, searchQuery);
      @SuppressWarnings("unchecked")
      List<Object[]> rows = query.getResultList();
      return rows.stream().map(row -> ArchiveRowMapper.map(row, RowValues::instantOrNull)).toList();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find archived jobs", e);
    }
  }
}
