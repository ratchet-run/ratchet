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
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import run.ratchet.api.JobStatus;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;

/** Tag reads and counts shared by the bundled SQL stores. */
public abstract class SqlTagOperations
    implements SqlOperations.Tags, SqlJobCrudOperations.TagCounts {
  protected final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final Function<Object, UUID> decodeId;
  private final int hydrationChunkSize;

  protected SqlTagOperations(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      Function<Object, UUID> decodeId,
      int hydrationChunkSize) {
    this.ctx = ctx;
    this.codec = codec;
    this.decodeId = decodeId;
    this.hydrationChunkSize = hydrationChunkSize;
  }

  protected abstract String executionNodeCountSql();

  protected static Map<String, Long> toStringCountMap(List<Object[]> rows) {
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

  @Override
  public int deleteTagsByJobId(UUID jobId) {
    try {
      // language=SQL
      String sql = "DELETE FROM scheduler_job_tag WHERE job_id = ?";
      return NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(jobId)).executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("delete job tags", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<JobStatus, Long> countJobsByStatusForTag(String tag) {
    try {
      // language=SQL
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
  public Map<String, Long> countJobsByExecutionNodeForTag(String tag) {
    try {
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), executionNodeCountSql())
              .setParameter(1, tag)
              .setParameter(2, tag)
              .getResultList();
      return toStringCountMap(rows);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("count jobs by execution node for tag", e);
    }
  }

  @SuppressWarnings("unchecked")
  public final void hydrateTagsSingle(JobEntity job) {
    if (job == null || job.getId() == null) return;
    try {
      // language=SQL
      String sql = "SELECT tag FROM scheduler_job_tag WHERE job_id = ?";
      List<String> tags =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, codec.uuid(job.getId()))
              .getResultList();
      if (!tags.isEmpty()) {
        job.setTags(tags);
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("hydrate job tags", e);
    }
  }

  public final void hydrateTagsBatch(List<JobEntity> jobs) {
    hydrateTagsBatch(jobs, "");
  }

  protected final void hydrateTagsBatch(List<JobEntity> jobs, String lockClause) {
    if (jobs.isEmpty()) return;
    try {
      List<UUID> ids = new ArrayList<>(jobs.size());
      Map<UUID, JobEntity> byId = new HashMap<>();
      for (JobEntity job : jobs) {
        if (job.getId() != null) {
          ids.add(job.getId());
          byId.put(job.getId(), job);
        }
      }
      if (ids.isEmpty()) return;
      int start = 0;
      while (start < ids.size()) {
        int end = start + Math.min(ids.size() - start, hydrationChunkSize);
        List<UUID> chunk = ids.subList(start, end);
        String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
        // language=SQL
        String sql =
            "SELECT job_id, tag FROM scheduler_job_tag WHERE job_id IN ("
                + placeholders
                + ") ORDER BY job_id"
                + lockClause;
        Query tagQuery = NativeQueries.create(ctx.em(), sql);
        int parameter = 1;
        for (UUID id : chunk) {
          tagQuery.setParameter(parameter++, codec.uuid(id));
        }
        @SuppressWarnings("unchecked")
        List<Object[]> rows = tagQuery.getResultList();
        applyHydratedTagRows(rows, byId);
        start = end;
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("hydrate job tags batch", e);
    }
  }

  private void applyHydratedTagRows(List<Object[]> rows, Map<UUID, JobEntity> byId) {
    for (Object[] row : rows) {
      UUID jobId = decodeId.apply(row[0]);
      String tag = (String) row[1];
      JobEntity job = byId.get(jobId);
      if (job == null) continue;
      List<String> tags = job.getTags();
      if (tags == null) {
        tags = new ArrayList<>();
        job.setTags(tags);
      }
      tags.add(tag);
    }
  }
}
