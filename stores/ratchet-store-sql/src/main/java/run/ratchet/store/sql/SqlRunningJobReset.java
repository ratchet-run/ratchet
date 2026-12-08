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

import static run.ratchet.store.entity.JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE;

import java.util.UUID;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.internal.NativeQueries;

/** Releases running jobs using the existing dialect statements. */
public final class SqlRunningJobReset {
  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final String resetOneSql;
  private final String resetAllSql;
  private final String closeExecutionsSql;

  public SqlRunningJobReset(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      String resetOneSql,
      String resetAllSql,
      String closeExecutionsSql) {
    this.ctx = ctx;
    this.codec = codec;
    this.resetOneSql = resetOneSql;
    this.resetAllSql = resetAllSql;
    this.closeExecutionsSql = closeExecutionsSql;
  }

  public boolean resetRunningJob(UUID id, String nodeId, long expectedClaimSeq) {
    return ctx.timedStoreOperation(
            "reset_running_job",
            () ->
                NativeQueries.create(ctx.em(), resetOneSql)
                    .setParameter(1, codec.uuid(id))
                    .setParameter(2, nodeId)
                    .setParameter(3, expectedClaimSeq)
                    .executeUpdate(),
            updated -> updated > 0 ? "updated" : "miss")
        > 0;
  }

  public int resetRunningJobs(String nodeId) {
    return ctx.timedStoreOperation(
        "reset_running_jobs",
        () -> {
          NativeQueries.create(ctx.em(), closeExecutionsSql)
              .setParameter(1, SHUTDOWN_RELEASE_ERROR_MESSAGE)
              .setParameter(2, nodeId)
              .executeUpdate();
          return NativeQueries.create(ctx.em(), resetAllSql)
              .setParameter(1, nodeId)
              .executeUpdate();
        },
        updated -> updated > 0 ? "updated" : "miss");
  }
}
