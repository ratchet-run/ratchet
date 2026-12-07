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
package run.ratchet.store.postgresql;

import jakarta.persistence.Query;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlTagOperations;

final class PostgresqlTagOperations extends SqlTagOperations {

  private static final int MAX_TAG_HYDRATION_IDS = 250;
  private static final int INSERT_TAG_BATCH_SIZE = 250;

  PostgresqlTagOperations(PostgresqlStoreContext ctx) {
    super(
        ctx, SqlDialectCodec.POSTGRESQL, PostgresqlJobRowMapper::uuidOrNull, MAX_TAG_HYDRATION_IDS);
  }

  @Override
  public void insertTags(UUID jobId, List<String> tags) {
    if (tags == null || tags.isEmpty()) {
      return;
    }
    try {
      List<String> uniqueTags = new ArrayList<>(new LinkedHashSet<>(tags));
      for (int start = 0; start < uniqueTags.size(); start += INSERT_TAG_BATCH_SIZE) {
        int end = Math.min(start + INSERT_TAG_BATCH_SIZE, uniqueTags.size());
        insertTagChunk(jobId, uniqueTags.subList(start, end));
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("insert job tags", e);
    }
  }

  private void insertTagChunk(UUID jobId, List<String> tags) {
    String placeholders = String.join(", ", Collections.nCopies(tags.size(), "(?, ?)"));
    // language=PostgreSQL
    String sql =
        """
        INSERT INTO scheduler_job_tag (job_id, tag) VALUES %s
        ON CONFLICT (job_id, tag) DO NOTHING
        """
            .formatted(placeholders);
    Query query = NativeQueries.create(ctx.em(), sql);
    int parameter = 1;
    for (String tag : tags) {
      query.setParameter(parameter++, jobId);
      query.setParameter(parameter++, tag);
    }
    query.executeUpdate();
  }

  @SuppressWarnings("unchecked")
  public List<UUID> findJobIdsByTag(String tag, int limit, int offset) {
    try {
      // language=PostgreSQL
      String sql =
          """
          SELECT job_id FROM scheduler_job_tag WHERE tag = ?
          ORDER BY job_id LIMIT ? OFFSET ?
          """;
      List<?> results =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, tag)
              .setParameter(2, limit)
              .setParameter(3, offset)
              .getResultList();
      return results.stream().map(PostgresqlJobRowMapper::uuidOrNull).toList();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find job ids by tag", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<String, Long> countJobsByParamForTag(String tag, String paramKey) {
    try {
      // language=PostgreSQL
      String sql =
          """
          SELECT j.params ->> ? AS param_value, COUNT(*) FROM scheduler_job j
          JOIN scheduler_job_tag t ON j.job_id = t.job_id
          WHERE t.tag = ? AND j.params ->> ? IS NOT NULL
          GROUP BY param_value
          ORDER BY param_value
          """;
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, paramKey)
              .setParameter(2, tag)
              .setParameter(3, paramKey)
              .getResultList();
      return toStringCountMap(rows);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("count jobs by param for tag", e);
    }
  }

  @Override
  protected String executionNodeCountSql() {
    return """
          SELECT node, SUM(c) FROM (
            SELECT q.picked_by AS node, COUNT(*) AS c
              FROM scheduler_job_queue q
              JOIN scheduler_job_tag t ON t.job_id = q.job_id
              WHERE t.tag = ? AND q.picked_by IS NOT NULL AND q.picked_by <> ''
              GROUP BY q.picked_by
            UNION ALL
            SELECT e.node_id AS node, COUNT(*) AS c
              FROM scheduler_job c2
              JOIN scheduler_job_tag t ON t.job_id = c2.job_id
              JOIN scheduler_job_execution e ON e.job_id = c2.job_id
              WHERE t.tag = ? AND c2.terminal_status IS NOT NULL
                AND e.id = (SELECT e2.id FROM scheduler_job_execution e2
                            WHERE e2.job_id = c2.job_id
                            ORDER BY e2.attempt DESC, e2.started_at DESC, e2.id DESC
                            LIMIT 1)
                AND e.node_id IS NOT NULL AND e.node_id <> ''
              GROUP BY e.node_id
          ) u GROUP BY node ORDER BY node
          """;
  }
}
