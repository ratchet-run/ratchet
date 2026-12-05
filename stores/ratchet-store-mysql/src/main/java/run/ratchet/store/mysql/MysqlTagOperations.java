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

import jakarta.persistence.Query;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.sql.SqlOperations;

final class MysqlTagOperations implements SqlOperations.Tags, SqlJobCrudOperations.TagCounts {

  static final int TAG_BUCKET_COUNT = 65_536;
  private static final int TAG_GUARD_CHUNK_SIZE = 500;
  private static final int MYSQL_NOWAIT_ERROR = 3572;

  private final MysqlStoreContext ctx;
  // A store instance connects to one server family; MySQL and MariaDB spell shared NOWAIT
  // differently.
  private volatile String sharedGuardClause;

  MysqlTagOperations(MysqlStoreContext ctx) {
    this.ctx = ctx;
  }

  void lockTagWrites(Collection<UUID> ids) {
    lockTagBuckets(ids, false);
  }

  void lockArchiveTags(Collection<UUID> ids) {
    lockTagBuckets(ids, true);
  }

  private void lockTagBuckets(Collection<UUID> ids, boolean exclusive) {
    if (ids.isEmpty()) return;
    int[] buckets =
        ids.stream().mapToInt(MysqlTagOperations::tagBucket).distinct().sorted().toArray();
    try {
      String clause = exclusive ? " FOR UPDATE NOWAIT" : sharedGuardClause();
      for (int start = 0; start < buckets.length; start += TAG_GUARD_CHUNK_SIZE) {
        int end = Math.min(start + TAG_GUARD_CHUNK_SIZE, buckets.length);
        String placeholders = String.join(",", Collections.nCopies(end - start, "?"));
        Query guard =
            NativeQueries.create(
                ctx.em(),
                "SELECT 1 FROM scheduler_job_tag_guard FORCE INDEX (PRIMARY)"
                    + " WHERE bucket_id IN ("
                    + placeholders
                    + ") ORDER BY bucket_id"
                    + clause);
        for (int i = start; i < end; i++) {
          guard.setParameter(i - start + 1, buckets[i]);
        }
        if (guard.getResultList().size() != end - start) {
          throw new IllegalStateException(
              "MySQL tag guard buckets are missing; apply the schema migration");
        }
      }
    } catch (RuntimeException failure) {
      for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
        if (cause instanceof SQLException sql && sql.getErrorCode() == MYSQL_NOWAIT_ERROR) {
          throw new RatchetTransientStoreException("MySQL tag guard is busy", failure);
        }
      }
      throw ctx.translateTransientStoreException("lock job tag buckets", failure);
    }
  }

  private String sharedGuardClause() {
    String clause = sharedGuardClause;
    if (clause == null) {
      String version =
          (String) NativeQueries.create(ctx.em(), "SELECT VERSION()").getSingleResult();
      clause =
          version.toLowerCase(Locale.ROOT).contains("mariadb")
              ? " LOCK IN SHARE MODE NOWAIT"
              : " FOR SHARE NOWAIT";
      sharedGuardClause = clause;
    }
    return clause;
  }

  // Fold the UUID's four 16-bit pairs from each half into the fixed bucket space.
  private static int tagBucket(UUID id) {
    long bits = id.getMostSignificantBits() ^ id.getLeastSignificantBits();
    return (int) (bits ^ (bits >>> 16) ^ (bits >>> 32) ^ (bits >>> 48)) & (TAG_BUCKET_COUNT - 1);
  }

  private static Map<String, Long> toStringCountMap(List<Object[]> rows) {
    Map<String, Long> counts = new TreeMap<>();
    for (Object[] row : rows) {
      String key = (String) row[0];
      if (key == null || key.isBlank()) {
        continue;
      }
      counts.put(key, ((Number) row[1]).longValue());
    }
    return counts;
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
      lockTagWrites(List.of(jobId));
      // Build a single INSERT IGNORE with one VALUES row per tag to avoid N round-trips.
      // language=MySQL
      String placeholders = String.join(",", Collections.nCopies(tags.size(), "(?,?)"));
      String sql = "INSERT IGNORE INTO scheduler_job_tag (job_id, tag) VALUES " + placeholders;
      byte[] jobIdBytes = UuidByteArrayConverter.toBytes(jobId);
      Query query = NativeQueries.create(ctx.em(), sql);
      int param = 1;
      for (String tag : tags) {
        query.setParameter(param++, jobIdBytes);
        query.setParameter(param++, tag);
      }
      query.executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("insert job tags", e);
    }
  }

  @Override
  public int deleteTagsByJobId(UUID jobId) {
    try {
      lockTagWrites(List.of(jobId));
      // language=MySQL
      String sql = "DELETE FROM scheduler_job_tag WHERE job_id = ?";
      return NativeQueries.create(ctx.em(), sql)
          .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete job tags", e);
    }
  }

  public List<UUID> findJobIdsByTag(String tag, int limit, int offset) {
    try {
      // ORDER BY job_id makes the "ordered" contract explicit in the query rather than relying on
      // the (tag, job_id) index returning rows in id order, which a plan change could break.
      // language=MySQL
      String sql =
          "SELECT job_id FROM scheduler_job_tag WHERE tag = ? ORDER BY job_id LIMIT ? OFFSET ?";
      List<?> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, tag)
              .setParameter(2, limit)
              .setParameter(3, offset)
              .getResultList();
      return rows.stream().map(MysqlJobRowMapper::uuidOrNull).collect(Collectors.toList());
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find job ids by tag", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<JobStatus, Long> countJobsByStatusForTag(String tag) {
    try {
      // language=MySQL
      String sql =
          """
          SELECT s, SUM(c) FROM (
            SELECT q.status AS s, COUNT(*) AS c FROM scheduler_job_queue q
              JOIN scheduler_job_tag t ON t.job_id = q.job_id
              WHERE t.tag = ? GROUP BY q.status
            UNION ALL
            SELECT c.terminal_status AS s, COUNT(*) AS c FROM scheduler_job c
              JOIN scheduler_job_tag t ON t.job_id = c.job_id
              WHERE t.tag = ? AND c.terminal_status IS NOT NULL
              GROUP BY c.terminal_status
          ) u GROUP BY s
          """;
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, tag)
              .setParameter(2, tag)
              .getResultList();
      Map<JobStatus, Long> counts = new EnumMap<>(JobStatus.class);
      for (Object[] row : rows) {
        counts.put(JobStatus.valueOf((String) row[0]), ((Number) row[1]).longValue());
      }
      return counts;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("count jobs by status for tag", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<String, Long> countJobsByParamForTag(String tag, String paramKey) {
    try {
      String jsonPath = toJsonFieldPath(paramKey);
      // language=MySQL
      String sql =
          """
          SELECT JSON_UNQUOTE(JSON_EXTRACT(j.params, ?)) AS param_value, COUNT(*)
          FROM scheduler_job j
          JOIN scheduler_job_tag t ON j.job_id = t.job_id
          WHERE t.tag = ?
            AND JSON_EXTRACT(j.params, ?) IS NOT NULL
          GROUP BY param_value
          ORDER BY param_value
          """;
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, jsonPath)
              .setParameter(2, tag)
              .setParameter(3, jsonPath)
              .getResultList();
      return toStringCountMap(rows);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("count jobs by param for tag", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<String, Long> countJobsByExecutionNodeForTag(String tag) {
    try {
      // language=MySQL
      String sql =
          """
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
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, tag)
              .setParameter(2, tag)
              .getResultList();
      return toStringCountMap(rows);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("count jobs by execution node for tag", e);
    }
  }

  @SuppressWarnings("unchecked")
  void hydrateTagsSingle(JobEntity job) {
    if (job == null || job.getId() == null) return;
    try {
      // language=MySQL
      String sql = "SELECT tag FROM scheduler_job_tag WHERE job_id = ?";
      List<String> tags =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, UuidByteArrayConverter.toBytes(job.getId()))
              .getResultList();
      if (!tags.isEmpty()) {
        job.setTags(tags);
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("hydrate job tags", e);
    }
  }

  void hydrateTagsBatch(List<JobEntity> jobs) {
    hydrateTagsBatch(jobs, false);
  }

  void hydrateArchivedTags(List<JobEntity> jobs) {
    hydrateTagsBatch(jobs, true);
  }

  private void hydrateTagsBatch(List<JobEntity> jobs, boolean current) {
    if (jobs.isEmpty()) return;
    try {
      List<UUID> ids = new ArrayList<>(jobs.size());
      Map<UUID, JobEntity> byId = new HashMap<>();
      for (JobEntity j : jobs) {
        if (j.getId() != null) {
          ids.add(j.getId());
          byId.put(j.getId(), j);
        }
      }
      if (ids.isEmpty()) return;
      String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
      // language=MySQL
      String sql =
          "SELECT job_id, tag FROM scheduler_job_tag WHERE job_id IN ("
              + placeholders
              + ") ORDER BY job_id"
              + (current ? " LOCK IN SHARE MODE" : "");
      Query tagQuery = NativeQueries.create(ctx.em(), sql);
      int parameter = 1;
      for (UUID id : ids) {
        tagQuery.setParameter(parameter++, UuidByteArrayConverter.toBytes(id));
      }
      @SuppressWarnings("unchecked")
      List<Object[]> rows = tagQuery.getResultList();
      for (Object[] row : rows) {
        UUID jid = MysqlJobRowMapper.uuidOrNull(row[0]);
        String tag = (String) row[1];
        JobEntity j = byId.get(jid);
        if (j == null) continue;
        List<String> tags = j.getTags();
        if (tags == null) {
          tags = new ArrayList<>();
          j.setTags(tags);
        }
        tags.add(tag);
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("hydrate job tags batch", e);
    }
  }
}
