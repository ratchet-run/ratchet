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
import java.util.Collections;
import java.util.List;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.StatusClassifier;

/** Executes job INSERT chunks within the caller's transaction using a dialect's row bindings. */
public final class SqlJobBulkInsert {

  private SqlJobBulkInsert() {}

  @FunctionalInterface
  public interface RowBinder {
    int bind(Query query, JobEntity job, Timestamp now, int parameter);
  }

  public static List<JobEntity> jobsWithQueueRows(List<JobEntity> jobs) {
    return jobs.stream()
        .filter(job -> job.getJobType() != JobExecutionType.RECURRING)
        .filter(
            job -> job.getStatus() == null || !StatusClassifier.isTerminalStatus(job.getStatus()))
        .toList();
  }

  // Prefix and row placeholders come from the dialect. Every job value is bound.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public static void execute(
      AbstractSqlStoreContext ctx,
      List<JobEntity> jobs,
      Timestamp now,
      int chunkSize,
      String prefix,
      String values,
      RowBinder binder) {
    for (int start = 0; start < jobs.size(); start += chunkSize) {
      List<JobEntity> chunk = jobs.subList(start, Math.min(start + chunkSize, jobs.size()));
      Query query =
          NativeQueries.create(
              ctx.em(), prefix + String.join(", ", Collections.nCopies(chunk.size(), values)));
      int parameter = 1;
      for (JobEntity job : chunk) {
        parameter = binder.bind(query, job, now, parameter);
      }
      query.executeUpdate();
    }
  }

  /** Detaches the given jobs. Other entities in a shared persistence context stay managed. */
  public static void detach(AbstractSqlStoreContext ctx, List<JobEntity> jobs) {
    for (JobEntity job : jobs) {
      if (ctx.em().contains(job)) {
        ctx.em().detach(job);
      }
    }
  }
}
