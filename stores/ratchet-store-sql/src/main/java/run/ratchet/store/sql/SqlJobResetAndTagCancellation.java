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
import java.util.function.ToIntFunction;
import run.ratchet.store.internal.NativeQueries;

/** Resets running jobs and invokes the installed dialect's tag cancellation strategy. */
public final class SqlJobResetAndTagCancellation {
  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final String resetOneSql;
  private final String resetAllSql;
  private final String closeExecutionsSql;
  private final ToIntFunction<String> cancelByTag;

  public SqlJobResetAndTagCancellation(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      String resetOneSql,
      String resetAllSql,
      String closeExecutionsSql,
      ToIntFunction<String> cancelByTag) {
    this.ctx = ctx;
    this.codec = codec;
    this.resetOneSql = resetOneSql;
    this.resetAllSql = resetAllSql;
    this.closeExecutionsSql = closeExecutionsSql;
    this.cancelByTag = cancelByTag;
  }

  public boolean resetRunningJob(UUID id, String nodeId, long expectedClaimSeq) {
    return ctx.timedStoreOperation(
            "reset_running_job",
            () -> {
              var reset =
                  NativeQueries.create(ctx.em(), resetOneSql).setParameter(1, codec.uuid(id));
              int claimSeqParameter = codec.bindExactTextKey(reset, 2, nodeId);
              return reset.setParameter(claimSeqParameter, expectedClaimSeq).executeUpdate();
            },
            updated -> updated > 0 ? "updated" : "miss")
        > 0;
  }

  public int resetRunningJobs(String nodeId) {
    return ctx.timedStoreOperation(
        "reset_running_jobs",
        () -> {
          var close =
              NativeQueries.create(ctx.em(), closeExecutionsSql)
                  .setParameter(1, SHUTDOWN_RELEASE_ERROR_MESSAGE);
          codec.bindExactTextKey(close, 2, nodeId);
          close.executeUpdate();
          var reset = NativeQueries.create(ctx.em(), resetAllSql);
          codec.bindExactTextKey(reset, 1, nodeId);
          return reset.executeUpdate();
        },
        updated -> updated > 0 ? "updated" : "miss");
  }

  public int cancelJobsByTag(String tag) {
    return ctx.timedStoreOperation(
        "cancel_jobs_by_tag",
        () -> cancelByTag.applyAsInt(tag),
        cancelled -> cancelled > 0 ? "updated" : "miss");
  }
}
