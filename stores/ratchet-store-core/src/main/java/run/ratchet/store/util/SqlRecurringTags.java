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
package run.ratchet.store.util;

import jakarta.persistence.EntityManager;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.TagStore;

/** Copies tags from live recurring masters before the transaction advances or exhausts them. */
public final class SqlRecurringTags {
  private SqlRecurringTags() {}

  public static void insertForChildren(
      EntityManager em, List<JobEntity> children, TagStore tags, Function<UUID, Object> encodeId) {
    for (var child : children) {
      if (child.getTags() != null && !child.getTags().isEmpty()) {
        tags.insertTags(child.getId(), child.getTags());
      }
    }
    // Bound the IN list for Oracle and the parameter count for SQL Server.
    for (int start = 0; start < children.size(); start += 500) {
      var chunk = children.subList(start, Math.min(start + 500, children.size()));
      var query =
          NativeQueries.create(
              em,
              "INSERT INTO scheduler_job_tag (job_id, tag) "
                  + "SELECT c.job_id, m.tag FROM scheduler_job c "
                  + "JOIN scheduler_job_tag m ON m.job_id = c.recurring_master_id "
                  + "LEFT JOIN scheduler_job_tag t ON t.job_id = c.job_id AND t.tag = m.tag "
                  + "WHERE t.job_id IS NULL AND c.job_id IN ("
                  + String.join(",", Collections.nCopies(chunk.size(), "?"))
                  + ")");
      int parameter = 1;
      for (var child : chunk) query.setParameter(parameter++, encodeId.apply(child.getId()));
      query.executeUpdate();
    }
  }
}
