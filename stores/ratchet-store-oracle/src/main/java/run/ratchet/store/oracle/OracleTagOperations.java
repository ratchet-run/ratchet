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
package run.ratchet.store.oracle;

import jakarta.persistence.Query;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlTagOperations;
import run.ratchet.store.util.RowValues;

final class OracleTagOperations extends SqlTagOperations {

  OracleTagOperations(OracleStoreContext ctx) {
    super(ctx, SqlDialectCodec.ORACLE, OracleJobRowMapper::uuidOrNull, Integer.MAX_VALUE);
  }

  private static String toJsonFieldPath(String fieldName) {
    String escapedFieldName = fieldName.replace("\\", "\\\\").replace("\"", "\\\"");
    return "$.\"" + escapedFieldName + "\"";
  }

  @Override
  public void insertTags(UUID jobId, List<String> tags) {
    if (tags == null || tags.isEmpty()) {
      return;
    }
    try {
      // Keep the duplicate check for committed rows. If another transaction inserts the same
      // association after that read, the insert hint skips only the conflicting primary key.
      List<String> distinctTags = tags.stream().distinct().toList();
      // language=Oracle
      String using =
          distinctTags.stream()
              .map(t -> "SELECT ? AS job_id, ? AS tag FROM dual")
              .collect(Collectors.joining(" UNION ALL "));
      String sql =
          """
          INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_job_tag(job_id, tag)) */
          INTO scheduler_job_tag (job_id, tag)
          SELECT s.job_id, s.tag FROM (%s) s
          WHERE NOT EXISTS (
            SELECT 1 FROM scheduler_job_tag d
            WHERE d.job_id = s.job_id AND d.tag = s.tag
          )
          """
              .formatted(using);
      byte[] jobIdBytes = UuidRawConverter.toBytes(jobId);
      Query query = NativeQueries.create(ctx.em(), sql);
      int param = 1;
      for (String tag : distinctTags) {
        query.setParameter(param++, jobIdBytes);
        query.setParameter(param++, tag);
      }
      query.executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("insert job tags", e);
    }
  }

  public List<UUID> findJobIdsByTag(String tag, int limit, int offset) {
    try {
      // ORDER BY job_id makes the "ordered" contract explicit in the query rather than relying on
      // the (tag, job_id) index returning rows in id order, which a plan change could break.
      // language=Oracle
      String sql =
          "SELECT job_id FROM scheduler_job_tag WHERE tag = ? ORDER BY job_id"
              + " OFFSET ? ROWS FETCH NEXT ? ROWS ONLY";
      List<?> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, tag)
              .setParameter(2, offset)
              .setParameter(3, limit)
              .getResultList();
      return rows.stream().map(OracleJobRowMapper::uuidOrNull).collect(Collectors.toList());
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find job ids by tag", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<String, Long> countJobsByParamForTag(String tag, String paramKey) {
    try {
      // Oracle requires a path literal. Escape its JSON property name and then its SQL quotes.
      String pathLiteral = "'" + toJsonFieldPath(paramKey).replace("'", "''") + "'";
      // Group short values in Oracle. CLOBs cannot be grouped, so carry the IDs of overflow
      // rows and extract their full values in the same statement snapshot.
      // language=Oracle
      String sql =
          """
          WITH matched AS (
            SELECT j.job_id, JSON_VALUE(j.params, %1$s) AS short_value
            FROM scheduler_job j
            JOIN scheduler_job_tag t ON j.job_id = t.job_id
            WHERE t.tag = ? AND JSON_EXISTS(j.params, %1$s)
          ), counted AS (
            SELECT short_value, CASE WHEN short_value IS NULL THEN job_id END AS overflow_id,
                   COUNT(*) AS value_count
            FROM matched
            GROUP BY short_value, CASE WHEN short_value IS NULL THEN job_id END
          )
          SELECT c.short_value, JSON_VALUE(j.params, %1$s RETURNING CLOB), c.value_count
          FROM counted c
          LEFT JOIN scheduler_job j ON j.job_id = c.overflow_id
          """
              .formatted(pathLiteral);
      Map<String, Long> counts = new TreeMap<>();
      try (Stream<Object[]> rows =
          NativeQueries.create(ctx.em(), sql).setParameter(1, tag).getResultStream()) {
        rows.forEach(
            row -> {
              String value = RowValues.stringOrNull(row[0] != null ? row[0] : row[1]);
              if (value != null && !value.isBlank()) {
                counts.merge(value, ((Number) row[2]).longValue(), Long::sum);
              }
            });
      }
      return counts;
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
              WHERE t.tag = ? AND q.picked_by IS NOT NULL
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
                            FETCH FIRST 1 ROWS ONLY)
                AND e.node_id IS NOT NULL
              GROUP BY e.node_id
          ) u GROUP BY node ORDER BY node
          """;
  }
}
